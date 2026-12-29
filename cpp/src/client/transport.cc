#include "transport.hpp"

#include "legacy_dialect.hpp"

#include <openssl/err.h>
#include <openssl/pem.h>
#include <openssl/ssl.h>
#include <openssl/x509v3.h>

#include <algorithm>
#include <cctype>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <memory>
#include <mutex>
#include <thread>
#include <utility>
#include <vector>

#include <boost/json.hpp>

#include <boost/asio/connect.hpp>
#include <boost/asio/write.hpp>

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>
#include <wincrypt.h>
#pragma comment(lib, "crypt32.lib")
#endif

namespace chargewire::client::detail {

namespace {

// Opens it as OpenSSL does when it loads it: on Windows, with a UTF-8 name.
bool Readable(const char* path) {
  const std::unique_ptr<BIO, decltype(&BIO_free)> file(BIO_new_file(path, "r"), &BIO_free);
  if (!file) ERR_clear_error();
  return file != nullptr;
}

std::string Lower(std::string_view text) {
  std::string out(text);
  std::transform(out.begin(), out.end(), out.begin(), [](unsigned char c) { return std::tolower(c); });
  return out;
}

std::string MediaType(std::string_view value) {
  auto semicolon = value.find(';');
  std::string type = Lower(value.substr(0, semicolon));
  while (!type.empty() && std::isspace(static_cast<unsigned char>(type.back()))) type.pop_back();
  return type;
}

bool IsIpLiteral(const std::string& host) {
  boost::system::error_code ec;
  net::ip::make_address(host, ec);
  return !ec;
}

#ifdef _WIN32
// The Windows certificate store's roots, added to the context's trust store.
bool AddWindowsRoots(ssl::context& context) {
  HCERTSTORE store = CertOpenSystemStoreA(0, "ROOT");
  if (!store) return false;
  X509_STORE* trust = SSL_CTX_get_cert_store(context.native_handle());
  bool any = false;
  PCCERT_CONTEXT cert = nullptr;
  while ((cert = CertEnumCertificatesInStore(store, cert)) != nullptr) {
    const unsigned char* data = cert->pbCertEncoded;
    X509* x509 = d2i_X509(nullptr, &data, static_cast<long>(cert->cbCertEncoded));
    if (x509 != nullptr) {
      any = X509_STORE_add_cert(trust, x509) == 1 || any;
      X509_free(x509);
    }
  }
  CertCloseStore(store, 0);
  return any;
}
#endif

// A TLS failure as the error the client reports. An alert the server sent about the
// client's certificate is the refusal it stands for (spec §4.4): certificate_revoked, or
// certificate_required when the client sent none. With TLS 1.3 the client's side
// of the handshake is over before the server checks the certificate, so such an alert
// arrives with the first read, not in the handshake; it is still not a failure to connect.
// Anything else at the TLS layer is tls_failed. The failure says which of the two it was: with
// TLS 1.2 a server that wants a certificate and gets none sends a general alert (`none_sent`:
// it asked for one).
Error TlsFailure(const boost::system::error_code& ec, const std::string& origin, std::string_view during, bool none_sent) {
  if (ec.category() == net::error::get_ssl_category()) {
    const char* refused = nullptr;
    const Failure failure = none_sent ? Failure::kClientCertificateRequired : Failure::kClientCertificateRefused;
    switch (ERR_GET_REASON(static_cast<unsigned long>(ec.value()))) {
      case SSL_R_SSLV3_ALERT_CERTIFICATE_REVOKED:
        return Error(0, "certificate_revoked", "the server at " + origin + " refused the client certificate: certificate revoked")
            .With(failure, ec.message());
      case SSL_R_TLSV13_ALERT_CERTIFICATE_REQUIRED:
        return Error(0, "certificate_required",
                     "the server at " + origin + " requires a client certificate, and none was sent")
            .With(Failure::kClientCertificateRequired, ec.message());
      case SSL_R_SSLV3_ALERT_HANDSHAKE_FAILURE:
        if (!none_sent) break;
        return Error(0, "client_tls_failed", std::string(during) + " " + origin + " failed: " + ec.message())
            .With(Failure::kClientCertificateRequired, ec.message());
      case SSL_R_SSLV3_ALERT_CERTIFICATE_EXPIRED: refused = "certificate expired"; break;
      case SSL_R_TLSV1_ALERT_UNKNOWN_CA: refused = "its issuer is not a certificate authority the server trusts"; break;
      case SSL_R_SSLV3_ALERT_BAD_CERTIFICATE: refused = "bad certificate"; break;
      case SSL_R_SSLV3_ALERT_UNSUPPORTED_CERTIFICATE: refused = "unsupported certificate"; break;
      case SSL_R_SSLV3_ALERT_CERTIFICATE_UNKNOWN: refused = "certificate unknown"; break;
      default: break;
    }
    if (refused != nullptr) {
      return Error(0, "client_tls_failed", "the server at " + origin + " refused the client certificate: " + refused)
          .With(failure, ec.message());
    }
  }
  return Error(0, "client_tls_failed", std::string(during) + " " + origin + " failed: " + ec.message());
}

bool IsTlsError(const boost::system::error_code& ec) {
  return ec.category() == net::error::get_ssl_category();
}

// Whether a failed handshake says that what the server sent is not TLS (a plain HTTP server
// answers the client's first message with an HTTP error).
bool IsNotTls(const boost::system::error_code& ec) {
  if (!IsTlsError(ec)) return false;
  switch (ERR_GET_REASON(static_cast<unsigned long>(ec.value()))) {
    case SSL_R_WRONG_VERSION_NUMBER:
    case SSL_R_PACKET_LENGTH_TOO_LONG:
    case SSL_R_HTTP_REQUEST:
#ifdef SSL_R_BAD_RECORD_TYPE
    case SSL_R_BAD_RECORD_TYPE:
#endif
      return true;
    default:
      return false;
  }
}

// What OpenSSL's verification result says about the server's certificate.
Failure FailureOfCertificate(int verify_error) {
  switch (verify_error) {
    case X509_V_ERR_CERT_HAS_EXPIRED:
      return Failure::kCertificateExpired;
    case X509_V_ERR_CERT_NOT_YET_VALID:
      return Failure::kCertificateNotYetValid;
    case X509_V_ERR_HOSTNAME_MISMATCH:
    case X509_V_ERR_IP_ADDRESS_MISMATCH:
      return Failure::kCertificateWrongName;
    case X509_V_ERR_UNABLE_TO_GET_ISSUER_CERT:  // of a certificate that was found among the trusted ones
      return Failure::kCertificateChainIncomplete;
    case X509_V_ERR_UNABLE_TO_GET_ISSUER_CERT_LOCALLY:
    case X509_V_ERR_UNABLE_TO_VERIFY_LEAF_SIGNATURE:
    case X509_V_ERR_DEPTH_ZERO_SELF_SIGNED_CERT:
    case X509_V_ERR_SELF_SIGNED_CERT_IN_CHAIN:
    case X509_V_ERR_CERT_UNTRUSTED:
    // A trusted certificate has the signer's name, but not its key.
    case X509_V_ERR_CERT_SIGNATURE_FAILURE:
    case X509_V_ERR_AKID_SKID_MISMATCH:
    case X509_V_ERR_AKID_ISSUER_SERIAL_MISMATCH:
      return Failure::kCertificateUntrusted;
    default:
      return Failure::kCertificateRefused;
  }
}

// The hosts a certificate is for, in its own words; `common_name`: they are only its Common Name.
std::vector<std::string> CertificateHosts(X509* certificate, bool& common_name) {
  std::vector<std::string> hosts;
  bool dns = false;
  auto* names = static_cast<GENERAL_NAMES*>(X509_get_ext_d2i(certificate, NID_subject_alt_name, nullptr, nullptr));
  for (int i = 0; names != nullptr && i < sk_GENERAL_NAME_num(names); i++) {
    const GENERAL_NAME* name = sk_GENERAL_NAME_value(names, i);
    if (name->type == GEN_DNS) {
      dns = true;
      hosts.emplace_back(reinterpret_cast<const char*>(ASN1_STRING_get0_data(name->d.dNSName)),
                         static_cast<std::size_t>(ASN1_STRING_length(name->d.dNSName)));
    } else if (name->type == GEN_IPADD) {
      const unsigned char* bytes = ASN1_STRING_get0_data(name->d.iPAddress);
      const int size = ASN1_STRING_length(name->d.iPAddress);
      if (size == 4) {
        net::ip::address_v4::bytes_type v4;
        std::copy_n(bytes, v4.size(), v4.begin());
        hosts.push_back(net::ip::make_address_v4(v4).to_string());
      } else if (size == 16) {
        net::ip::address_v6::bytes_type v6;
        std::copy_n(bytes, v6.size(), v6.begin());
        hosts.push_back(net::ip::make_address_v6(v6).to_string());
      }
    }
  }
  GENERAL_NAMES_free(names);
  common_name = hosts.empty();
  if (dns) return hosts;
  // Without a DNS name in its extension, the Common Name counts for a host name.
  auto* subject = X509_get_subject_name(certificate);
  const int at = X509_NAME_get_index_by_NID(subject, NID_commonName, -1);
  if (at < 0) return hosts;
  unsigned char* text = nullptr;
  const int size = ASN1_STRING_to_UTF8(&text, X509_NAME_ENTRY_get_data(X509_NAME_get_entry(subject, at)));
  if (size > 0) hosts.emplace_back(reinterpret_cast<const char*>(text), static_cast<std::size_t>(size));
  OPENSSL_free(text);
  return hosts;
}

// Why a certificate that verifies is not the host's.
Failure WrongName(X509* certificate, const std::string& host, std::string& words) {
  bool common_name = false;
  const auto hosts = CertificateHosts(certificate, common_name);
  constexpr std::size_t kShown = 5;
  for (std::size_t i = 0; i < hosts.size() && i < kShown; i++) words += (i == 0 ? "it is for " : ", ") + hosts[i];
  if (hosts.size() > kShown) words += ", ...";
  if (hosts.empty()) words = "it names no host";
  const bool listed = common_name && !hosts.empty() && hosts.front() == host;
  return listed ? Failure::kCertificateNameNotListed : Failure::kCertificateWrongName;
}

// Sees whether the server's side of a handshake asks for a client certificate.
void WatchHandshake(int sent, int, int type, const void* data, std::size_t size, SSL*, void* asked) {
  if (sent == 0 && type == SSL3_RT_HANDSHAKE && size > 0 &&
      *static_cast<const unsigned char*>(data) == SSL3_MT_CERTIFICATE_REQUEST) {
    *static_cast<bool*>(asked) = true;
  }
}

// ---- server_resuming (spec §11.2) ----

constexpr auto kDefaultResumeWait = std::chrono::seconds(3);
constexpr auto kMaxResumeWait = std::chrono::seconds(60);
// Whatever Retry-After says: a "0" must not send requests back to back for the whole resume timeout.
constexpr auto kMinResumeWait = std::chrono::seconds(1);

std::mutex resume_sleep_mutex;
std::function<void(std::chrono::milliseconds)> resume_sleep;  // tests only

std::mutex resolver_mutex;
std::function<std::vector<tcp::endpoint>(const std::string&)> resolver_for_tests;  // tests only

void ResumeSleep(std::chrono::milliseconds wait) {
  std::function<void(std::chrono::milliseconds)> sleep;
  {
    std::lock_guard lock(resume_sleep_mutex);
    sleep = resume_sleep;
  }
  if (sleep) {
    sleep(wait);
  } else {
    std::this_thread::sleep_for(wait);
  }
}

// The problem document of a server_resuming answer, or nullopt for any other answer.
std::optional<boost::json::object> ResumingProblem(std::string_view content_type, const std::string& body) {
  if (MediaType(content_type) != "application/problem+json" && MediaType(content_type) != "application/json") {
    return std::nullopt;
  }
  boost::system::error_code ec;
  boost::json::value value = boost::json::parse(body, ec);
  if (ec || !value.is_object()) return std::nullopt;
  const auto* code = value.as_object().if_contains("code");
  if (code == nullptr || !code->is_string() || code->as_string() != "server_resuming") return std::nullopt;
  return std::move(value.as_object());
}

}  // namespace

void SetResolverForTesting(std::function<std::vector<tcp::endpoint>(const std::string&)> resolve) {
  std::lock_guard lock(resolver_mutex);
  resolver_for_tests = std::move(resolve);
}

std::chrono::milliseconds ResumeWait(std::string_view retry_after) {
  while (!retry_after.empty() && std::isspace(static_cast<unsigned char>(retry_after.front()))) retry_after.remove_prefix(1);
  while (!retry_after.empty() && std::isspace(static_cast<unsigned char>(retry_after.back()))) retry_after.remove_suffix(1);
  if (retry_after.empty() || retry_after.size() > 9 ||
      !std::all_of(retry_after.begin(), retry_after.end(), [](unsigned char c) { return std::isdigit(c); })) {
    return kDefaultResumeWait;
  }
  const auto seconds = std::chrono::seconds(std::stol(std::string(retry_after)));
  return std::clamp<std::chrono::milliseconds>(seconds, kMinResumeWait, kMaxResumeWait);
}

void SetResumeSleepForTesting(std::function<void(std::chrono::milliseconds)> sleep) {
  std::lock_guard lock(resume_sleep_mutex);
  resume_sleep = std::move(sleep);
}

std::optional<std::string> FindSystemCaCertFile() {
  if (const char* env = std::getenv("SSL_CERT_FILE"); env != nullptr && *env != '\0' && Readable(env)) {
    return std::string(env);
  }
  static constexpr const char* kBundles[] = {
      "/etc/ssl/certs/ca-certificates.crt",    // Debian, Ubuntu, Alpine
      "/etc/pki/tls/certs/ca-bundle.crt",      // RHEL, CentOS, Fedora, Amazon Linux
      "/etc/ssl/ca-bundle.pem",                // OpenSUSE
      "/etc/pki/tls/cacert.pem",               // OpenELEC
      "/etc/ssl/cert.pem",                     // macOS, Alpine, BSD
      "/usr/local/etc/openssl@3/cert.pem",     // Homebrew (Intel)
      "/opt/homebrew/etc/openssl@3/cert.pem",  // Homebrew (Apple Silicon)
  };
  for (const char* path : kBundles) {
    if (Readable(path)) return std::string(path);
  }
  return std::nullopt;
}

namespace {

// The server-certificate check a context was made with (TlsOptions::check_server_certificate),
// kept in the context's own data so that every connection made with it asks it.
struct ServerCertificateCheck {
  std::function<std::string(const std::vector<std::string>&, const std::string&)> check;
  std::function<void(const std::string&)> on_refused;
};

int ServerCertificateCheckIndex() {
  static const int index = SSL_CTX_get_ex_new_index(
      0, nullptr, nullptr, nullptr, [](void*, void* data, CRYPTO_EX_DATA*, int, long, void*) {
        delete static_cast<ServerCertificateCheck*>(data);
      });
  return index;
}

const ServerCertificateCheck* ServerCertificateCheckOf(const ssl::context& context) {
  return static_cast<const ServerCertificateCheck*>(
      SSL_CTX_get_ex_data(const_cast<ssl::context&>(context).native_handle(), ServerCertificateCheckIndex()));
}

// The CRLs of `path` into `store`: for each issuer the newest (by CRL number, else by its last
// update), a delta CRL refused; then every certificate of a verified chain is checked.
void LoadCrls(X509_STORE* store, const std::string& path) {
  BIO* bio = BIO_new_file(path.c_str(), "r");
  if (bio == nullptr) throw Error(0, "client_tls_failed", "cannot read the CRL file " + path);
  std::vector<X509_CRL*> crls;
  while (X509_CRL* crl = PEM_read_bio_X509_CRL(bio, nullptr, nullptr, nullptr)) crls.push_back(crl);
  ERR_clear_error();
  BIO_free(bio);
  struct Free {
    std::vector<X509_CRL*>& crls;
    ~Free() {
      for (X509_CRL* crl : crls) X509_CRL_free(crl);
    }
  } free_all{crls};
  if (crls.empty()) throw Error(0, "client_tls_failed", "the CRL file " + path + " holds no CRL");
  auto number = [](X509_CRL* crl) {
    ASN1_INTEGER* n = static_cast<ASN1_INTEGER*>(X509_CRL_get_ext_d2i(crl, NID_crl_number, nullptr, nullptr));
    long value = n ? ASN1_INTEGER_get(n) : -1;
    ASN1_INTEGER_free(n);
    return value;
  };
  std::vector<X509_CRL*> kept;
  for (X509_CRL* crl : crls) {
    if (void* delta = X509_CRL_get_ext_d2i(crl, NID_delta_crl, nullptr, nullptr)) {
      ASN1_INTEGER_free(static_cast<ASN1_INTEGER*>(delta));
      throw Error(0, "client_tls_failed", "the CRL file " + path + " holds a delta CRL, which is not supported");
    }
    auto same = std::find_if(kept.begin(), kept.end(),
                             [&](X509_CRL* other) { return X509_NAME_cmp(X509_CRL_get_issuer(other), X509_CRL_get_issuer(crl)) == 0; });
    if (same == kept.end()) {
      kept.push_back(crl);
      continue;
    }
    const long a = number(crl), b = number(*same);
    const bool newer = a != b ? a > b : ASN1_TIME_compare(X509_CRL_get0_lastUpdate(crl), X509_CRL_get0_lastUpdate(*same)) > 0;
    if (newer) *same = crl;
  }
  for (X509_CRL* crl : kept) {
    if (X509_STORE_add_crl(store, crl) != 1) throw Error(0, "client_tls_failed", "cannot use a CRL of " + path);
  }
  X509_STORE_set_flags(store, X509_V_FLAG_CRL_CHECK | X509_V_FLAG_CRL_CHECK_ALL);
}

}  // namespace

static std::string CheckServerCertificate(const ssl::context& context, X509* leaf) {
  const auto* found = ServerCertificateCheckOf(context);
  if (found == nullptr || !found->check) return {};
  std::vector<std::string> uris;
  if (auto* names = static_cast<GENERAL_NAMES*>(X509_get_ext_d2i(leaf, NID_subject_alt_name, nullptr, nullptr))) {
    for (int i = 0; i < sk_GENERAL_NAME_num(names); ++i) {
      const GENERAL_NAME* name = sk_GENERAL_NAME_value(names, i);
      if (name->type != GEN_URI) continue;
      const ASN1_IA5STRING* uri = name->d.uniformResourceIdentifier;
      uris.emplace_back(reinterpret_cast<const char*>(ASN1_STRING_get0_data(uri)), static_cast<std::size_t>(ASN1_STRING_length(uri)));
    }
    GENERAL_NAMES_free(names);
  }
  std::string common_name;
  // `auto`: on Windows, <wincrypt.h> (included above) defines X509_NAME as a macro.
  if (auto* subject = X509_get_subject_name(leaf)) {
    const int at = X509_NAME_get_index_by_NID(subject, NID_commonName, -1);
    if (at >= 0) {
      const ASN1_STRING* data = X509_NAME_ENTRY_get_data(X509_NAME_get_entry(subject, at));
      common_name.assign(reinterpret_cast<const char*>(ASN1_STRING_get0_data(data)), static_cast<std::size_t>(ASN1_STRING_length(data)));
    }
  }
  try {
    return found->check(uris, common_name);
  } catch (const std::exception& e) {
    return std::string("the certificate could not be checked: ") + e.what();
  }
}

std::shared_ptr<ssl::context> MakeTlsContext(const TlsOptions& options) {
  auto context = std::make_shared<ssl::context>(ssl::context::tls_client);
  SSL_CTX_set_min_proto_version(context->native_handle(), TLS1_2_VERSION);
  auto load = [&](const char* what, const std::string& path, auto&& action) {
    if (!Readable(path.c_str())) throw Error(0, "client_tls_failed", std::string("cannot read the ") + what + " " + path);
    boost::system::error_code ec;
    action(ec);
    if (ec) throw Error(0, "client_tls_failed", std::string("cannot load the ") + what + " " + path + ": " + ec.message());
  };
  if (options.skip_verify) {
    context->set_verify_mode(ssl::verify_none);
  } else {
    context->set_verify_mode(ssl::verify_peer);
    if (!options.root_certs_file.empty()) {
      load("root certificates", options.root_certs_file,
           [&](auto& ec) { context->load_verify_file(options.root_certs_file, ec); });
    } else if (auto bundle = FindSystemCaCertFile()) {
      boost::system::error_code ec;
      context->load_verify_file(*bundle, ec);
    } else {
#ifdef _WIN32
      if (!AddWindowsRoots(*context)) context->set_default_verify_paths();
#else
      context->set_default_verify_paths();
#endif
    }
    if (!options.crl_file.empty()) LoadCrls(SSL_CTX_get_cert_store(context->native_handle()), options.crl_file);
    if (options.check_server_certificate || options.on_server_certificate_refused) {
      SSL_CTX_set_ex_data(context->native_handle(), ServerCertificateCheckIndex(),
                          new ServerCertificateCheck{options.check_server_certificate, options.on_server_certificate_refused});
    }
  }
  if (!options.cert_file.empty() || !options.key_file.empty()) {
    if (options.cert_file.empty() || options.key_file.empty()) {
      throw Error(0, "client_tls_failed", "a client certificate needs both its certificate and its private key");
    }
    load("client certificate", options.cert_file,
         [&](auto& ec) { context->use_certificate_chain_file(options.cert_file, ec); });
    load("client private key", options.key_file,
         [&](auto& ec) { context->use_private_key_file(options.key_file, ssl::context::pem, ec); });
  }
  return context;
}

std::string Reply::Header(std::string_view name) const {
  auto it = headers.find(legacy ? LegacyHeaderName(name) : std::string(name));
  return it == headers.end() ? std::string() : std::string(it->value());
}

std::string Reply::ContentType() const { return MediaType(Header("Content-Type")); }

std::string UrlEncode(std::string_view text) {
  static constexpr char kHex[] = "0123456789ABCDEF";
  std::string out;
  for (unsigned char c : text) {
    if (std::isalnum(c) || c == '-' || c == '_' || c == '.' || c == '~') {
      out += static_cast<char>(c);
    } else {
      out += '%';
      out += kHex[c >> 4];
      out += kHex[c & 15];
    }
  }
  return out;
}

// ---- BodyReader ----

BodyReader::BodyReader(Transport& transport, uint64_t generation)
    : transport_(transport), generation_(generation),
      parser_(std::make_unique<http::response_parser<http::buffer_body>>()) {
  parser_->body_limit(boost::none);
  parser_->header_limit(64 * 1024);
}

BodyReader::~BodyReader() {
  if (transport_.active_ == this) {
    transport_.active_ = nullptr;
    if (!done_) transport_.Drop();
  }
}

int BodyReader::status() const { return static_cast<int>(parser_->get().result_int()); }
const http::fields& BodyReader::headers() const { return parser_->get().base(); }

std::string BodyReader::Header(std::string_view name) const {
  auto it = headers().find(transport_.Legacy() ? LegacyHeaderName(name) : std::string(name));
  return it == headers().end() ? std::string() : std::string(it->value());
}

std::string BodyReader::ContentType() const { return MediaType(Header("Content-Type")); }

std::size_t BodyReader::Read(char* out, std::size_t size) {
  if (replay_at_ < replay_.size() && size > 0) {
    const std::size_t n = std::min(size, replay_.size() - replay_at_);
    std::memcpy(out, replay_.data() + replay_at_, n);
    replay_at_ += n;
    return n;
  }
  if (done_ || size == 0) return 0;
  if (transport_.generation_ != generation_ || transport_.active_ != this) {
    throw Error(0, "client_connection_failed", "the response was abandoned before its end");
  }
  // The caller's buffer is filled as far as the body goes: one socket read is at most
  // 64 KiB (Beast's window), and a read that returned after each one cost a run of the
  // loop per 64 KiB, which kept a large result at a few dozen MB/s. Here the reads go on,
  // in one run of the loop, until the buffer is full, the body ends, or a read brings
  // nothing more for now.
  std::size_t filled = 0;
  while (filled < size) {
    if (parser_->is_done()) {
      done_ = true;
      transport_.active_ = nullptr;
      if (!parser_->keep_alive()) transport_.Drop();
      break;
    }
    parser_->get().body().data = out + filled;
    parser_->get().body().size = size - filled;
    boost::system::error_code ec;
    transport_.WithStream([&](auto& stream) {
      ec = transport_.Run([&](auto handler) {
        http::async_read_some(stream, transport_.buffer_, *parser_, std::move(handler));
      });
    });
    if (ec == http::error::need_buffer) ec = {};
    const std::size_t got = (size - filled) - parser_->get().body().size;
    if (ec) {
      transport_.active_ = nullptr;
      const Error tls = transport_.TlsError(ec, "the TLS connection to");
      transport_.Drop();
      done_ = true;
      if (IsTlsError(ec)) throw tls;
      throw Error(0, "client_connection_failed",
                  "the connection to " + transport_.Origin() + " ended in the middle of a response: " + ec.message())
          .With(ec == beast::error::timeout ? Failure::kNoAnswer : Failure::kNone, ec.message());
    }
    filled += got;
    if (parser_->is_done()) {
      done_ = true;
      transport_.active_ = nullptr;
      if (!parser_->keep_alive()) transport_.Drop();
      break;
    }
    // Something arrived and the socket may hold no more yet: hand it over rather than
    // wait for the rest (a stream's reader asks for exactly what its next message needs,
    // and a short read is what it expects).
    if (got > 0 && filled >= (64 * 1024) && transport_.NothingReadable()) break;
  }
  return filled;
}

std::string BodyReader::ReadAll() {
  std::string body;
  char buffer[16 * 1024];
  while (std::size_t n = Read(buffer, sizeof(buffer))) body.append(buffer, n);
  return body;
}

// ---- Transport ----

std::chrono::steady_clock::time_point Transport::AnswerDue() const {
  if (answer_by_ != std::chrono::steady_clock::time_point{}) return answer_by_;
  if (answer_within_.count() > 0) return std::chrono::steady_clock::now() + answer_within_;
  return {};
}

std::chrono::steady_clock::time_point Transport::ConnectDue() const {
  const auto due = std::chrono::steady_clock::now() + connect_timeout_;
  return answer_by_ == std::chrono::steady_clock::time_point{} ? due : std::min(due, answer_by_);
}

constexpr std::size_t kReadBuffer = 64 * 1024;  // what one http::async_read_some takes at most

Transport::Transport(std::string host, uint16_t port, std::shared_ptr<ssl::context> tls,
                     std::chrono::milliseconds connect_timeout, std::shared_ptr<const std::atomic<bool>> legacy,
                     std::chrono::milliseconds resume_timeout,
                     std::function<bool(const ResumeProgress&)> on_resuming)
    : host_(std::move(host)), port_(port), tls_(std::move(tls)), connect_timeout_(connect_timeout),
      resume_timeout_(resume_timeout), on_resuming_(std::move(on_resuming)), legacy_(std::move(legacy)) {
  if (host_.size() > 2 && host_.front() == '[' && host_.back() == ']') host_ = host_.substr(1, host_.size() - 2);
  // Beast reads as much as the buffer has spare room for (at most 64 KiB), and a buffer
  // left to grow on its own stayed at its 512-byte minimum: a result came in 512 bytes
  // per socket read and per run of the loop, a few dozen MB/s. Room for a full read.
  buffer_.reserve(kReadBuffer);
}

Transport::~Transport() { Drop(); }

bool Transport::NothingReadable() {
  if (buffer_.size() > 0) return false;
  if (secure_ && SSL_pending(secure_->native_handle()) > 0) return false;
  boost::system::error_code ec;
  beast::tcp_stream& lowest = secure_ ? beast::get_lowest_layer(*secure_) : *plain_;
  return ec || lowest.socket().available(ec) == 0;
}

std::string Transport::Origin() const {
  const bool v6 = host_.find(':') != std::string::npos;
  return std::string(tls_ ? "https://" : "http://") + (v6 ? "[" + host_ + "]" : host_) + ":" + std::to_string(port_);
}

template <class Op>
boost::system::error_code Transport::Run(Op&& op) {
  boost::system::error_code result = net::error::operation_aborted;
  bool done = false;
  // With a wait check, a timer beside the operation asks every so often whether to wait on.
  // The wait counts from when this operation began: a read that brought bytes has ended,
  // so it is the time in which the server sent nothing (or took nothing of a write). The
  // timer outlives the operation, so that a stream read in many small operations arms it
  // once a turn and not once a read.
  const std::chrono::milliseconds every =
      connected_ && wait_check_ ? wait_check_->every() : std::chrono::milliseconds(0);
  waiting_ = every.count() > 0;
  gave_up_.clear();
  if (waiting_) {
    wait_started_ = std::chrono::steady_clock::now();
    if (!wait_armed_) ArmWaitCheck(every);
  }
  op([&](boost::system::error_code ec, auto&&...) {
    result = ec;
    done = true;
  });
  io_.restart();
  while (!done && io_.run_one() > 0) {
  }
  // What the operation left ready to run (the handler of a deadline it cancelled) runs with
  // the next operation, or when the connection is dropped: polling for it here cost a turn
  // of the reactor per read.
  waiting_ = false;
  if (!gave_up_.empty() && (!done || result)) {
    const std::string why = std::move(gave_up_);
    gave_up_.clear();
    Drop();
    throw Error(0, "client_wait_abandoned", why);
  }
  if (!done) result = net::error::operation_aborted;
  return result;
}

void Transport::ArmWaitCheck(std::chrono::milliseconds after) {
  wait_armed_ = true;
  wait_timer_.expires_after(after);
  wait_timer_.async_wait([this](boost::system::error_code ec) {
    wait_armed_ = false;
    // No operation waits now: the next one that does arms the timer again.
    if (ec || !waiting_) return;
    const std::chrono::milliseconds every = wait_check_ ? wait_check_->every() : std::chrono::milliseconds(0);
    if (every.count() <= 0) return;
    const auto waited = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - wait_started_);
    if (waited < every) {
      // Armed under an earlier operation: this one's first turn ends later.
      ArmWaitCheck(every - waited);
      return;
    }
    gave_up_ = wait_check_->Ask(waited);
    if (gave_up_.empty()) {
      ArmWaitCheck(every);
      return;
    }
    // Closing the socket ends the operation (operation_aborted), and with it the run.
    boost::system::error_code ignored;
    if (secure_) {
      beast::get_lowest_layer(*secure_).socket().shutdown(tcp::socket::shutdown_both, ignored);
      beast::get_lowest_layer(*secure_).close();
    } else if (plain_) {
      plain_->socket().shutdown(tcp::socket::shutdown_both, ignored);
      plain_->close();
    }
  });
}

template <class F>
void Transport::WithStream(F&& f) {
  if (secure_) {
    f(*secure_);
  } else {
    f(*plain_);
  }
}

void Transport::SetTimeout(std::chrono::milliseconds timeout) {
  beast::tcp_stream& lowest = secure_ ? beast::get_lowest_layer(*secure_) : *plain_;
  if (deadline_ != std::chrono::steady_clock::time_point{}) {
    lowest.expires_at(deadline_);
  } else if (timeout.count() > 0) {
    lowest.expires_after(timeout);
  } else {
    lowest.expires_never();
  }
}

Error Transport::TlsError(const boost::system::error_code& ec, std::string_view during) const {
  const bool none_sent = certificate_asked_ && secure_ && SSL_get_certificate(secure_->native_handle()) == nullptr;
  return TlsFailure(ec, Origin(), during, none_sent);
}

template <class F>
auto Transport::Marked(F&& f) {
  try {
    return f();
  } catch (Error& e) {
    e.set_answered(heard_->load());
    throw;
  }
}

// The addresses are tried in their order, the next one when one fails, and also when one has
// said nothing for a while: a name often has an address that is dead for this computer, and that
// one must not use up the time of the one that works. The first to connect is taken; a slow one
// is not given up while another is tried.
boost::system::error_code Transport::ConnectAny(std::vector<tcp::endpoint> addresses, std::chrono::steady_clock::time_point due,
                                                std::unique_ptr<tcp::socket>& connected) {
  struct Race : std::enable_shared_from_this<Race> {
    Race(net::io_context& context, std::vector<tcp::endpoint> a) : io(context), addresses(std::move(a)), next_one(io), limit(io) {}
    net::io_context& io;
    std::vector<tcp::endpoint> addresses;
    std::vector<std::unique_ptr<tcp::socket>> sockets;
    std::size_t failed = 0;
    std::chrono::steady_clock::duration patience{};
    net::steady_timer next_one;
    net::steady_timer limit;
    std::function<void(boost::system::error_code, std::unique_ptr<tcp::socket>)> finish;

    void End(boost::system::error_code ec, std::unique_ptr<tcp::socket> winner = nullptr) {
      if (!finish) return;
      auto done = std::exchange(finish, nullptr);
      next_one.cancel();
      limit.cancel();
      boost::system::error_code ignored;
      for (auto& socket : sockets) {
        if (socket) socket->close(ignored);
      }
      done(ec, std::move(winner));
    }
    void Try() {
      const std::size_t i = sockets.size();
      if (i == addresses.size()) return;
      sockets.push_back(std::make_unique<tcp::socket>(io));
      sockets[i]->async_connect(addresses[i], [self = shared_from_this(), i](boost::system::error_code ec) {
        if (!self->finish) return;
        if (!ec) return self->End({}, std::move(self->sockets[i]));
        self->failed++;
        if (self->failed == self->addresses.size()) return self->End(ec);
        self->Try();  // nothing left to try: the others are waited for
      });
      if (sockets.size() == addresses.size()) return;
      next_one.expires_after(patience);
      next_one.async_wait([self = shared_from_this(), i](boost::system::error_code ec) {
        if (!ec && self->finish && self->sockets.size() == i + 1) self->Try();
      });
    }
  };
  if (addresses.empty()) return net::error::host_not_found;
  auto race = std::make_shared<Race>(io_, std::move(addresses));
  const auto share = (due - std::chrono::steady_clock::now()) / static_cast<int>(race->addresses.size());
  race->patience = std::clamp<std::chrono::steady_clock::duration>(share, std::chrono::milliseconds(1), std::chrono::seconds(1));
  return Run([&](auto handler) {
    auto shared = std::make_shared<decltype(handler)>(std::move(handler));
    race->finish = [shared, &connected](boost::system::error_code ec, std::unique_ptr<tcp::socket> socket) {
      connected = std::move(socket);
      (*shared)(ec);
    };
    race->limit.expires_at(due);
    race->limit.async_wait([race](boost::system::error_code ec) {
      if (!ec) race->End(beast::error::timeout);
    });
    race->Try();
  });
}

void Transport::Fail(std::string_view what, const boost::system::error_code& ec) {
  const Error tls = TlsError(ec, "the TLS connection to");
  Drop();
  if (IsTlsError(ec)) throw tls;
  if (ec == beast::error::timeout) {
    throw Error(0, "client_connection_failed", std::string(what) + " " + Origin() + " timed out").With(Failure::kNoAnswer);
  }
  throw Error(0, "client_connection_failed", std::string(what) + " " + Origin() + " failed: " + ec.message())
      .With(Failure::kNoHttpAnswer, ec.message());
}

void Transport::Connect() {
  Drop();
  tcp::resolver resolver(io_);
  tcp::resolver::results_type endpoints;
  const auto asked = std::chrono::steady_clock::now();
  boost::system::error_code ec = Run([&](auto handler) {
    resolver.async_resolve(host_, std::to_string(port_),
                           [&endpoints, handler = std::move(handler)](boost::system::error_code e,
                                                                      tcp::resolver::results_type r) mutable {
                             endpoints = std::move(r);
                             handler(e);
                           });
  });
  if (ec) {
    throw Error(0, "client_connection_failed", "could not resolve host '" + host_ + "': " + ec.message())
        .With(ec == net::error::host_not_found_try_again ? Failure::kHostLookupFailed : Failure::kHostNotFound, ec.message());
  }

  if (answer_by_ != std::chrono::steady_clock::time_point{}) answer_by_ += std::chrono::steady_clock::now() - asked;
  // IPv4 addresses first on Windows: there a refused connection takes about two seconds
  // (Windows retries the SYN), and "localhost" resolves to ::1 before 127.0.0.1, so every
  // connection to a server listening on 127.0.0.1 (the default) waited that long first.
  // Elsewhere the resolver's order, which a refusal costs nothing to walk.
  std::vector<tcp::endpoint> ordered(endpoints.begin(), endpoints.end());
  {
    std::lock_guard lock(resolver_mutex);
    if (resolver_for_tests) ordered = resolver_for_tests(host_);
  }
#ifdef _WIN32
  std::stable_partition(ordered.begin(), ordered.end(), [](const tcp::endpoint& e) { return e.address().is_v4(); });
#endif
  std::unique_ptr<tcp::socket> socket;
  ec = ConnectAny(std::move(ordered), ConnectDue(), socket);
  if (ec) {
    Drop();
    if (ec == beast::error::timeout) {
      throw Error(0, "client_connection_failed", "connecting to " + Origin() + " timed out").With(Failure::kConnectTimedOut);
    }
    // The system gave up by itself, sooner than the connect timeout.
    const Failure failure = ec == net::error::timed_out ? Failure::kConnectTimedOut : Failure::kConnectFailed;
    throw Error(0, "client_connection_failed", "could not connect to " + Origin() + ": " + ec.message())
        .With(failure, ec.message());
  }
  if (tls_) {
    secure_ = std::make_unique<beast::ssl_stream<beast::tcp_stream>>(std::move(*socket), *tls_);
  } else {
    plain_ = std::make_unique<beast::tcp_stream>(std::move(*socket));
  }
  beast::tcp_stream& lowest = secure_ ? beast::get_lowest_layer(*secure_) : *plain_;
  lowest.socket().set_option(tcp::no_delay(true), ec);
  // A receive buffer the server can run ahead into: a result stream is read in pieces, and
  // with the default few hundred KiB the writer blocked after each piece, so every piece
  // cost a wake-up on each side.
  lowest.socket().set_option(net::socket_base::receive_buffer_size(4 * 1024 * 1024), ec);
  if (secure_) {
    // A fully qualified name ("db.example.com.") names the same host, but certificates and SNI
    // carry it without the final dot (RFC 6066 §3): sent with it, every certificate check failed.
    std::string tls_name = host_;
    if (tls_name.size() > 1 && tls_name.back() == '.') tls_name.pop_back();
    if (!IsIpLiteral(tls_name) && !SSL_set_tlsext_host_name(secure_->native_handle(), tls_name.c_str())) {
      Drop();
      throw Error(0, "client_tls_failed", "cannot set the TLS server name for " + host_);
    }
    // Why the server's certificate was refused here (its revocation, the caller's check), if it was.
    auto refusal = std::make_shared<std::string>();
    auto failure = std::make_shared<Failure>(Failure::kNone);
    auto words = std::make_shared<std::string>();  // what to add for a person, when the refusal says too little
    if (SSL_CTX_get_verify_mode(tls_->native_handle()) != SSL_VERIFY_NONE) {
      secure_->set_verify_callback([host_check = ssl::host_name_verification(tls_name), tls = tls_, refusal, failure, words, tls_name](
                                       bool preverified, ssl::verify_context& verify) mutable {
        X509_STORE_CTX* store = verify.native_handle();
        if (!preverified) {
          if (refusal->empty()) {
            const int error = X509_STORE_CTX_get_error(store);
            *refusal = error == X509_V_ERR_CERT_REVOKED ? std::string("its certificate is revoked")
                                                         : std::string(X509_verify_cert_error_string(error));
            *failure = FailureOfCertificate(error);
          }
          return false;
        }
        if (!host_check(preverified, verify)) {
          if (refusal->empty()) {
            *refusal = "its certificate does not name the host";
            *failure = WrongName(X509_STORE_CTX_get0_cert(store), tls_name, *words);
          }
          return false;
        }
        if (X509_STORE_CTX_get_error_depth(store) == 0) {
          if (std::string why = CheckServerCertificate(*tls, X509_STORE_CTX_get_current_cert(store)); !why.empty()) {
            *refusal = std::move(why);
            *failure = Failure::kCertificateRefused;
            return false;
          }
        }
        return true;
      });
    }
    certificate_asked_ = false;
    SSL_set_msg_callback(secure_->native_handle(), &WatchHandshake);
    SSL_set_msg_callback_arg(secure_->native_handle(), &certificate_asked_);
    lowest.expires_at(ConnectDue());
    ec = Run([&](auto handler) { secure_->async_handshake(ssl::stream_base::client, std::move(handler)); });
    SSL_set_msg_callback(secure_->native_handle(), nullptr);
    if (ec) {
      Error error = TlsError(ec, "the TLS handshake with");
      Drop();
      if (ec == beast::error::timeout) {
        throw Error(0, "client_tls_failed", "the TLS handshake with " + Origin() + " timed out")
            .With(Failure::kHandshakeTimedOut);
      }
      // A caller that asked about refusals (check_server_certificate, on_server_certificate_refused)
      // is told, and gets server_certificate_refused; any other caller gets the TLS failure as
      // before (client_tls_failed, OpenSSL's reason).
      if (const auto* found = ServerCertificateCheckOf(*tls_); found != nullptr && !refusal->empty()) {
        if (found->on_refused) {
          try {
            found->on_refused(*refusal);
          } catch (...) {
          }
        }
        throw Error(0, "server_certificate_refused", "the server at " + Origin() + " was refused: " + *refusal)
            .With(*failure, words->empty() ? *refusal : *words);
      }
      if (!refusal->empty()) throw std::move(error).With(*failure, words->empty() ? *refusal : *words);
      if (error.failure() != Failure::kNone) throw error;  // about the client's certificate
      if (IsNotTls(ec)) throw std::move(error).With(Failure::kNotTls, ec.message());
      // Any other TLS error is one side refusing the other, which the error's text says.
      throw std::move(error).With(IsTlsError(ec) ? Failure::kNone : Failure::kHandshakeClosed, ec.message());
    }
  }
  lowest.expires_never();
  buffer_.clear();
  connected_ = true;
}

void Transport::Drop() {
  generation_++;
  active_ = nullptr;
  connected_ = false;
  boost::system::error_code ignored;
  if (secure_) {
    beast::get_lowest_layer(*secure_).socket().shutdown(tcp::socket::shutdown_both, ignored);
    beast::get_lowest_layer(*secure_).close();
  }
  if (plain_) {
    plain_->socket().shutdown(tcp::socket::shutdown_both, ignored);
    plain_->close();
  }
  // Let the closed streams' cancelled handlers run before the streams go.
  io_.restart();
  io_.poll();
  secure_.reset();
  plain_.reset();
  buffer_.clear();
}

void Transport::Close() { Drop(); }

std::unique_ptr<BodyReader> Transport::Open(http::request<http::string_body> request, const ChunkSource* chunks,
                                            std::chrono::milliseconds timeout) {
  return Marked([&] { return OpenWaiting(std::move(request), chunks, timeout); });
}

std::unique_ptr<BodyReader> Transport::OpenWaiting(http::request<http::string_body> request, const ChunkSource* chunks,
                                                   std::chrono::milliseconds timeout) {
  // A streamed body is spent once sent, so such a request can't be sent again.
  if (resume_timeout_.count() <= 0 || chunks != nullptr) return OpenOnce(std::move(request), chunks, timeout);
  using clock = std::chrono::steady_clock;
  const auto started = clock::now();
  auto give_up = started + resume_timeout_;
  if (timeout.count() > 0) give_up = std::min(give_up, started + timeout);
  int attempt = 0;
  while (true) {
    std::chrono::milliseconds attempt_timeout = timeout;
    if (timeout.count() > 0) {
      attempt_timeout = std::max(std::chrono::milliseconds(1),
                                 std::chrono::duration_cast<std::chrono::milliseconds>(started + timeout - clock::now()));
    }
    auto reader = OpenOnce(request, nullptr, attempt_timeout);
    if (reader->status() != 503) return reader;
    // A 503's body is a short problem document: read it to see whether the server is
    // resuming, and hand it out again when it isn't.
    {
      // Read within the call's own time limit, as Exchange reads a body.
      struct ResetDeadline {
        Transport& t;
        ~ResetDeadline() { t.deadline_ = {}; }
      } reset{*this};
      if (timeout.count() > 0 && connected_) {
        deadline_ = started + timeout;
        WithStream([&](auto&) { SetTimeout(timeout); });
      } else if (answer_due_ != clock::time_point{} && connected_) {
        deadline_ = answer_due_;
        WithStream([&](auto&) { SetTimeout(timeout); });
      }
      reader->replay_ = reader->ReadAll();
      reader->replay_at_ = 0;
    }
    auto problem = ResumingProblem(reader->ContentType(), reader->replay_);
    if (!problem) return reader;
    ++attempt;
    const auto wait = ResumeWait(reader->Header("Retry-After"));
    const auto* detail_value = problem->if_contains("detail");
    const std::string detail = detail_value != nullptr && detail_value->is_string()
                                   ? std::string(detail_value->as_string())
                                   : std::string("the server is resuming");
    // The server's own error, saying how long we waited and why we stopped.
    auto give_up_now = [&](std::string_view why) {
      const auto waited = std::chrono::duration_cast<std::chrono::seconds>(clock::now() - started).count();
      std::string text = detail;
      if (waited > 0) text += " (" + std::string(why) + " after " + std::to_string(waited) + " s of retries)";
      (*problem)["detail"] = text;
      throw Error::FromProblem(503, *problem);
    };
    if (clock::now() + wait > give_up) give_up_now("still resuming");  // the deadline would pass first
    if (!on_resuming_) {
      ResumeSleep(wait);
      continue;
    }
    // With a progress callback: tell it at the start of the wait and about once a second,
    // so it can show a countdown, and stop as soon as it says so.
    auto remaining = wait;
    while (remaining.count() > 0) {
      ResumeProgress progress;
      progress.attempt = attempt;
      progress.retry_in = remaining;
      progress.elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(clock::now() - started);
      progress.resume_timeout = resume_timeout_;
      progress.detail = detail;
      bool go_on = true;
      try {
        go_on = on_resuming_(progress);
      } catch (...) {
        // A failing callback must not change what the request does.
      }
      if (!go_on) give_up_now("stopped waiting");
      const auto step = std::min<std::chrono::milliseconds>(remaining, std::chrono::seconds(1));
      ResumeSleep(step);
      remaining -= step;
    }
  }
}

std::unique_ptr<BodyReader> Transport::OpenOnce(http::request<http::string_body> request, const ChunkSource* chunks,
                                                std::chrono::milliseconds timeout) {
  if (active_ != nullptr) Drop();  // the last response wasn't read to its end
  deadline_ = timeout.count() > 0 ? std::chrono::steady_clock::now() + timeout
                                  : std::chrono::steady_clock::time_point{};
  struct ResetDeadline {
    Transport& t;
    ~ResetDeadline() { t.deadline_ = {}; }
  } reset{*this};
  if (request.find(http::field::host) == request.end()) request.set(http::field::host, host_);
  if (Legacy()) ToLegacyHeaders(request);
  if (chunks != nullptr) {
    request.body().clear();
    request.chunked(true);
  } else {
    request.prepare_payload();
  }

  for (int attempt = 0;; attempt++) {
    const bool reused = connected_;
    if (!connected_) Connect();
    answer_due_ = AnswerDue();
    if (timeout.count() <= 0) deadline_ = answer_due_;
    bool sent_chunk = false;
    boost::system::error_code ec;
    try {
      WithStream([&](auto& stream) {
      SetTimeout(timeout);
      if (chunks == nullptr) {
        ec = Run([&](auto handler) { http::async_write(stream, request, std::move(handler)); });
        return;
      }
      http::request_serializer<http::string_body> serializer(request);
      ec = Run([&](auto handler) { http::async_write_header(stream, serializer, std::move(handler)); });
      while (!ec) {
        std::optional<std::string> piece = (*chunks)();
        if (!piece) break;
        if (piece->empty()) continue;
        sent_chunk = true;
        ec = Run([&](auto handler) {
          net::async_write(stream, http::make_chunk(net::buffer(*piece)), std::move(handler));
        });
      }
      if (!ec) {
        ec = Run([&](auto handler) { net::async_write(stream, http::make_chunk_last(), std::move(handler)); });
      }
      });
    } catch (...) {
      Drop();  // a body producer that failed leaves a half-sent request
      throw;
    }
    // A write that failed on a connection the server had closed: send again on a new one
    // (only before any of a chunked body was used up). Never after a timeout: the server may be
    // at work on it.
    const bool can_retry = reused && attempt == 0 && !sent_chunk;
    if (ec && ec != beast::error::timeout && can_retry) {
      Drop();
      continue;
    }
    // On a failed write, the server may still have answered (an upload refused early).
    auto reader = std::make_unique<BodyReader>(*this, generation_);
    boost::system::error_code read_ec;
    WithStream([&](auto& stream) {
      SetTimeout(timeout);
      read_ec = Run([&](auto handler) {
        http::async_read_header(stream, buffer_, *reader->parser_, std::move(handler));
      });
    });
    if (read_ec) {
      const bool nothing_read = !reader->parser_->got_some();
      if (nothing_read && can_retry && !ec && read_ec != beast::error::timeout) {
        Drop();
        continue;
      }
      // Whether the server sent anything, and whether that was HTTP. A TLS server answers
      // plain HTTP with an alert (its first byte is 0x15).
      const auto held = buffer_.data();
      const bool anything = !nothing_read || held.size() > 0;
      const bool alert = !tls_ && held.size() > 0 && *static_cast<const unsigned char*>(held.data()) == 0x15;
      const bool not_http = read_ec.category() == http::make_error_code(http::error::bad_version).category() &&
                            read_ec != http::error::end_of_stream && read_ec != http::error::partial_message;
      if (anything && !alert) heard_->store(true);
      // An alert about the client's certificate says more than the write it made fail.
      const auto& cause = ec && !IsTlsError(read_ec) ? ec : read_ec;
      if (anything && (alert || not_http)) {
        try {
          Fail("the request to", cause);
        } catch (Error& e) {
          throw std::move(e).With(alert ? Failure::kTlsAnswer : Failure::kNotHttp, alert ? "" : cause.message());
        }
      }
      Fail("the request to", cause);
    }
    heard_->store(true);
    active_ = reader.get();
    if (reader->parser_->is_done()) {
      reader->done_ = true;
      active_ = nullptr;
      if (!reader->parser_->keep_alive()) Drop();
    }
    if (timeout.count() == 0) {
      deadline_ = {};
      if (connected_) WithStream([&](auto&) { SetTimeout(std::chrono::milliseconds(0)); });
    }
    return reader;
  }
}

Reply Transport::Exchange(http::request<http::string_body> request, const ChunkSource* chunks,
                          std::chrono::milliseconds timeout, Reply* partial) {
  const auto deadline = timeout.count() > 0 ? std::chrono::steady_clock::now() + timeout
                                            : std::chrono::steady_clock::time_point{};
  auto reader = Open(std::move(request), chunks, timeout);
  Reply reply;
  reply.legacy = Legacy();
  reply.status = reader->status();
  reply.headers = reader->headers();
  if (partial != nullptr) *partial = reply;
  deadline_ = timeout.count() > 0 ? deadline : answer_due_;
  struct ResetDeadline {
    Transport& t;
    ~ResetDeadline() { t.deadline_ = {}; }
  } reset{*this};
  if (connected_ && deadline_ != std::chrono::steady_clock::time_point{}) {
    WithStream([&](auto&) { SetTimeout(timeout); });
  }
  reply.body = Marked([&] { return reader->ReadAll(); });
  return reply;
}

}  // namespace chargewire::client::detail
