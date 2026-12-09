// A server-side TLS stream owns the BIO it reads and writes ciphertext through, and frees it
// with the stream: one connection's BIO must not outlive it.
#include <gtest/gtest.h>

#include <openssl/bio.h>
#include <openssl/ssl.h>

#include <boost/asio.hpp>
#include <chrono>
#include <memory>

#include "tls_stream.hpp"

namespace {

// Sees the BIO being freed: OpenSSL calls a BIO's callback with BIO_CB_FREE only when its
// last reference goes.
long SeeFree(BIO* bio, int operation, const char*, size_t, int, long, int result, size_t*) {
  if (operation == BIO_CB_FREE) *reinterpret_cast<bool*>(BIO_get_callback_arg(bio)) = true;
  return result;
}

TEST(TlsStream, FreesItsBioWithTheStream) {
  std::unique_ptr<SSL_CTX, decltype(&SSL_CTX_free)> context(SSL_CTX_new(TLS_server_method()), &SSL_CTX_free);
  ASSERT_NE(context, nullptr);
  boost::asio::io_context io;
  bool freed = false;
  {
    chargewire::detail::TlsStream stream(chargewire::detail::TlsStream::next_layer_type(io), context.get(),
                                         std::chrono::seconds(5));
    BIO* bio = SSL_get_rbio(stream.native_handle());
    ASSERT_NE(bio, nullptr);
    ASSERT_EQ(bio, SSL_get_wbio(stream.native_handle()));
    BIO_set_callback_arg(bio, reinterpret_cast<char*>(&freed));
    BIO_set_callback_ex(bio, SeeFree);
  }
  EXPECT_TRUE(freed) << "the stream's BIO outlived the stream";
}

}  // namespace
