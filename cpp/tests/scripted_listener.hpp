// Tests only: a listener on 127.0.0.1 that plays the servers a client can meet by mistake: one
// that takes the connection and says nothing, one that hangs up, one that answers with these
// bytes, over TLS with a certificate made for the test when asked. And those certificates.
#pragma once

#include <atomic>
#include <filesystem>
#include <fstream>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/ssl.hpp>
#include <boost/asio/write.hpp>
#include <openssl/bio.h>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/x509v3.h>

namespace chargewire_test_stub {

// A certificate and its key, in PEM.
struct TestCertificate {
  std::string certificate;
  std::string key;
};

// A certificate for `name` ("DNS:localhost", "IP:127.0.0.1"), valid from `from_days` to `to_days`
// from now, signed by `issuer` or by itself. `name` "" for none. `common_name`: the subject's.
inline TestCertificate MakeCertificate(const std::string& name, int from_days, int to_days,
                                       const TestCertificate* issuer = nullptr, bool ca = false, std::string common_name = "") {
  auto pem = [](auto&& write) {
    std::unique_ptr<BIO, decltype(&BIO_free)> bio(BIO_new(BIO_s_mem()), &BIO_free);
    write(bio.get());
    char* data = nullptr;
    const long size = BIO_get_mem_data(bio.get(), &data);
    return std::string(data, static_cast<std::size_t>(size));
  };
  using Key = std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)>;
  using Cert = std::unique_ptr<X509, decltype(&X509_free)>;
  Key key(EVP_EC_gen("P-256"), &EVP_PKEY_free);
  Cert cert(X509_new(), &X509_free);
  X509_set_version(cert.get(), 2);
  ASN1_INTEGER_set(X509_get_serialNumber(cert.get()), static_cast<long>(std::random_device{}() & 0x7FFFFFFF));
  X509_time_adj_ex(X509_getm_notBefore(cert.get()), from_days, -60, nullptr);
  X509_time_adj_ex(X509_getm_notAfter(cert.get()), to_days, 0, nullptr);
  X509_set_pubkey(cert.get(), key.get());
  if (common_name.empty()) common_name = ca ? "Test CA" : "Test server";
  std::unique_ptr<X509_NAME, decltype(&X509_NAME_free)> subject(X509_NAME_new(), &X509_NAME_free);
  X509_NAME_add_entry_by_txt(subject.get(), "CN", MBSTRING_ASC, reinterpret_cast<const unsigned char*>(common_name.c_str()), -1, -1, 0);
  X509_set_subject_name(cert.get(), subject.get());
  Cert issuer_cert(nullptr, &X509_free);
  Key issuer_key(nullptr, &EVP_PKEY_free);
  if (issuer != nullptr) {
    std::unique_ptr<BIO, decltype(&BIO_free)> c(BIO_new_mem_buf(issuer->certificate.data(), -1), &BIO_free);
    std::unique_ptr<BIO, decltype(&BIO_free)> k(BIO_new_mem_buf(issuer->key.data(), -1), &BIO_free);
    issuer_cert.reset(PEM_read_bio_X509(c.get(), nullptr, nullptr, nullptr));
    issuer_key.reset(PEM_read_bio_PrivateKey(k.get(), nullptr, nullptr, nullptr));
  }
  X509* signer = issuer_cert ? issuer_cert.get() : cert.get();
  X509_set_issuer_name(cert.get(), X509_get_subject_name(signer));
  X509V3_CTX context;
  X509V3_set_ctx_nodb(&context);
  X509V3_set_ctx(&context, signer, cert.get(), nullptr, nullptr, 0);
  auto extend = [&](int nid, const std::string& value) {
    X509_EXTENSION* extension = X509V3_EXT_conf_nid(nullptr, &context, nid, value.c_str());
    if (extension == nullptr) throw std::runtime_error("cannot make the extension " + value);
    X509_add_ext(cert.get(), extension, -1);
    X509_EXTENSION_free(extension);
  };
  if (ca) extend(NID_basic_constraints, "critical,CA:TRUE");
  if (!name.empty()) extend(NID_subject_alt_name, name);
  if (X509_sign(cert.get(), issuer_key ? issuer_key.get() : key.get(), EVP_sha256()) == 0) {
    throw std::runtime_error("cannot sign the certificate");
  }
  return {pem([&](BIO* bio) { PEM_write_bio_X509(bio, cert.get()); }),
          pem([&](BIO* bio) { PEM_write_bio_PrivateKey(bio, key.get(), nullptr, nullptr, 0, nullptr, nullptr); })};
}

// A folder for one test's files, gone with it. Names are UTF-8, on Windows too.
class TestFolder {
 public:
  TestFolder() {
    path_ = std::filesystem::temp_directory_path() / ("cw-connect-" + std::to_string(std::random_device{}()));
    std::filesystem::create_directories(path_);
  }
  ~TestFolder() {
    std::error_code ignored;
    std::filesystem::remove_all(path_, ignored);
  }
  std::string Write(const std::string& name, const std::string& text) const {
    const auto path = path_ / std::filesystem::path(std::u8string(name.begin(), name.end()));
    std::ofstream(path, std::ios::binary) << text;
    return Utf8(path);
  }
  std::string path() const { return Utf8(path_); }

 private:
  static std::string Utf8(const std::filesystem::path& path) {
    const auto text = path.u8string();
    return {text.begin(), text.end()};
  }

  std::filesystem::path path_;
};

// What a TLS listener asks of its clients: a certificate signed by `ca`.
struct ClientCheck {
  std::string ca;
  bool tls12 = false;  // speak TLS 1.2, where a refusal is part of the handshake
};

class ScriptedListener {
 public:
  // `answer` unset: a connection is taken and nothing is ever sent on it. Set: once the client
  // has sent something, it gets these bytes ("" for none) and the connection is closed.
  explicit ScriptedListener(std::optional<std::string> answer, std::optional<TestCertificate> tls = std::nullopt,
                            std::optional<ClientCheck> clients = std::nullopt)
      : answer_(std::move(answer)), tls_(std::move(tls)), clients_(std::move(clients)), acceptor_(io_, {boost::asio::ip::make_address("127.0.0.1"), 0}) {
    port_ = acceptor_.local_endpoint().port();
    thread_ = std::thread([this] { Run(); });
  }
  ~ScriptedListener() {
    stopping_ = true;
    {
      std::lock_guard lock(mutex_);
      for (auto& socket : sockets_) {
        boost::system::error_code ignored;
        socket->shutdown(tcp::socket::shutdown_both, ignored);
      }
    }
    try {  // wake the accept
      boost::asio::io_context io;
      tcp::socket poke(io);
      poke.connect({boost::asio::ip::make_address("127.0.0.1"), port_});
    } catch (...) {
    }
    thread_.join();
    for (auto& connection : connections_) connection.join();
  }
  uint16_t port() const { return port_; }
  int connections() const { return accepted_; }

 private:
  using tcp = boost::asio::ip::tcp;

  void Run() {
    while (!stopping_) {
      auto socket = std::make_shared<tcp::socket>(io_);
      boost::system::error_code ec;
      acceptor_.accept(*socket, ec);
      if (ec || stopping_) break;
      accepted_++;
      std::lock_guard lock(mutex_);
      sockets_.push_back(socket);  // kept open until the test ends
      if (answer_) connections_.emplace_back([this, socket] { Serve(*socket); });
    }
  }
  void Serve(tcp::socket& socket) {
    boost::system::error_code ec;
    char buffer[16 * 1024];
    if (tls_) {
      boost::asio::ssl::context context(boost::asio::ssl::context::tls_server);
      context.use_certificate_chain(boost::asio::buffer(tls_->certificate));
      context.use_private_key(boost::asio::buffer(tls_->key), boost::asio::ssl::context::pem);
      if (clients_) {
        context.add_certificate_authority(boost::asio::buffer(clients_->ca));
        context.set_verify_mode(boost::asio::ssl::verify_peer | boost::asio::ssl::verify_fail_if_no_peer_cert);
        if (clients_->tls12) SSL_CTX_set_max_proto_version(context.native_handle(), TLS1_2_VERSION);
      }
      boost::asio::ssl::stream<tcp::socket&> stream(socket, context);
      stream.handshake(boost::asio::ssl::stream_base::server, ec);
      if (!ec) stream.read_some(boost::asio::buffer(buffer), ec);
      if (!ec) boost::asio::write(stream, boost::asio::buffer(*answer_), ec);
    } else {
      socket.read_some(boost::asio::buffer(buffer), ec);
      if (!ec) boost::asio::write(socket, boost::asio::buffer(*answer_), ec);
    }
    // Sent whole before the close: the client sees an end, not a reset that drops the answer.
    socket.shutdown(tcp::socket::shutdown_send, ec);
    while (!ec && socket.read_some(boost::asio::buffer(buffer), ec) > 0) {
    }
  }

  std::optional<std::string> answer_;
  std::optional<TestCertificate> tls_;
  std::optional<ClientCheck> clients_;
  boost::asio::io_context io_;
  tcp::acceptor acceptor_;
  uint16_t port_ = 0;
  std::atomic<bool> stopping_ = false;
  std::atomic<int> accepted_ = 0;
  std::mutex mutex_;
  std::vector<std::shared_ptr<tcp::socket>> sockets_;
  std::vector<std::thread> connections_;
  std::thread thread_;
};

// An address that takes no connection and doesn't refuse one either, as a dead machine's: a
// listener whose queue is full. (Windows refuses instead.)
class DeadAddress {
 public:
  DeadAddress() : acceptor_(io_) {
    const boost::asio::ip::tcp::endpoint any(boost::asio::ip::make_address("127.0.0.1"), 0);
    acceptor_.open(any.protocol());
    acceptor_.bind(any);
    acceptor_.listen(1);  // macOS takes 0 for "as many as there can be"
    endpoint_ = acceptor_.local_endpoint();
    for (int i = 0; i < 16; i++) {
      queued_.push_back(std::make_unique<boost::asio::ip::tcp::socket>(io_));
      queued_.back()->async_connect(endpoint_, [](boost::system::error_code) {});  // begun, and never waited for
    }
  }
  const boost::asio::ip::tcp::endpoint& endpoint() const { return endpoint_; }

 private:
  boost::asio::io_context io_;
  boost::asio::ip::tcp::acceptor acceptor_;
  boost::asio::ip::tcp::endpoint endpoint_;
  std::vector<std::unique_ptr<boost::asio::ip::tcp::socket>> queued_;
};

// A port nothing listens on: one the system had free a moment ago. (Kept bound without a
// listener, macOS drops the connection attempt instead of refusing it.)
inline uint16_t ClosedPort() {
  boost::asio::io_context io;
  boost::asio::ip::tcp::acceptor acceptor(io, {boost::asio::ip::make_address("127.0.0.1"), 0});
  return acceptor.local_endpoint().port();
}

inline std::string HttpAnswer(const std::string& status, const std::string& body, const std::string& headers = "") {
  return "HTTP/1.1 " + status + "\r\nContent-Type: text/html\r\nConnection: close\r\n" + headers +
         "Content-Length: " + std::to_string(body.size()) + "\r\n\r\n" + body;
}

}  // namespace chargewire_test_stub
