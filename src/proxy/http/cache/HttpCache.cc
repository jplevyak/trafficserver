/** @file

  HTTP objects in the cache.

  @section license License

  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
 */

#include "proxy/http/HttpCache.h"

#include "proxy/hdrs/MIME.h"
#include "proxy/hdrs/URL.h"
#include "proxy/http/HttpTransactCache.h"
#include "tscore/Arena.h"

#include <type_traits>

// http_info() views a CacheAlternate as an HTTPInfo: each starts with, and an HTTPInfo is no more than, a pointer to the
// HTTPCacheAlt.
static_assert(std::is_standard_layout_v<HTTPInfo> && sizeof(HTTPInfo) == sizeof(HTTPCacheAlt *));
static_assert(std::is_standard_layout_v<CacheAlternate>);

namespace
{
/// An HTTPInfo for the handle @a alt.
struct Info : public HTTPInfo {
  explicit Info(void *alt) { m_alt = static_cast<HTTPCacheAlt *>(alt); }
};

std::string
url_text(HTTPHdr *request)
{
  if (!request->valid()) {
    return {};
  }
  // The URL cached in the header may refer to a heap that is gone, such as that of a finished transaction.
  request->mark_target_dirty();
  int const length = request->url_printed_length();
  if (length <= 0) {
    return {};
  }
  std::string text(length, '\0');
  int         index  = 0;
  int         offset = 0;
  if (request->url_print(text.data(), static_cast<int>(text.size()), &index, &offset) == 0) {
    return {};
  }
  text.resize(index);
  return text;
}

class HttpAlternateCodec : public CacheAlternateCodec
{
public:
  void *
  copy(void *alt) const override
  {
    Info     from(alt);
    HTTPInfo to;
    to.copy(&from);
    return to.m_alt;
  }

  void
  destroy(void *alt) const override
  {
    Info(alt).destroy();
  }

  CacheKey
  object_key(void *alt) const override
  {
    return Info(alt).object_key_get();
  }

  void
  set_object_key(void *alt, CacheKey const &key) const override
  {
    CacheKey copy{key};
    Info(alt).object_key_set(copy);
  }

  int64_t
  object_size(void *alt) const override
  {
    return Info(alt).object_size_get();
  }

  void
  set_object_size(void *alt, int64_t size) const override
  {
    Info(alt).object_size_set(size);
  }

  FragOffset *
  frag_offsets(void *alt) const override
  {
    return Info(alt).get_frag_table();
  }

  int
  frag_offset_count(void *alt) const override
  {
    return Info(alt).get_frag_offset_count();
  }

  void
  push_frag_offset(void *alt, FragOffset offset) const override
  {
    Info(alt).push_frag_offset(offset);
  }

  void
  copy_frag_offsets(void *to_alt, void *from) const override
  {
    static_cast<HTTPCacheAlt *>(to_alt)->copy_frag_offsets_from(static_cast<HTTPCacheAlt *>(from));
  }

  int
  marshal_length(void *alt) const override
  {
    return Info(alt).marshal_length();
  }

  int
  marshal(void *alt, char *buf, int len) const override
  {
    return Info(alt).marshal(buf, len);
  }

  int
  min_marshal_length() const override
  {
    return sizeof(HTTPCacheAlt);
  }

  int
  unmarshal(char *buf, int len, ts::VersionNumber version, RefCountObj *block) const override
  {
    if (version < CACHE_DB_FRAG_OFFSET_TABLE_VERSION) {
      return HTTPInfo::unmarshal_v24_1(buf, len, block);
    }
    return HTTPInfo::unmarshal(buf, len, block);
  }

  int
  attach(char *buf, int len, void **alt) const override
  {
    // The well-known string indexes, presence bits and slot accelerators these headers carry were rebuilt by
    // HTTPInfo::unmarshal(), which every marshalled object passes through exactly once.
    HTTPInfo  info;
    int const used = info.get_handle(buf, len);
    *alt           = info.m_alt;
    return used;
  }

  bool
  is_size_consistent(void *alt, int64_t size) const override
  {
    MIMEField *field = Info(alt).response_get()->field_find(static_cast<std::string_view>(MIME_FIELD_CONTENT_LENGTH));
    return field == nullptr || field->value_get_int64() == size;
  }

  std::string_view
  hostname(void *alt) const override
  {
    return Info(alt).request_get()->host_get();
  }

  std::string
  describe(void *alt) const override
  {
    return url_text(Info(alt).request_get());
  }

  std::string
  describe_block(char const *buf, int len) const override
  {
    if (len < min_marshal_length()) {
      return "too short for an alternate";
    }
    auto const  magic = reinterpret_cast<HTTPCacheAlt const *>(buf)->m_magic;
    char const *state = "bogus";
    switch (magic) {
    case CacheAltMagic::ALIVE:
      state = "alive";
      break;
    case CacheAltMagic::MARSHALED:
    case CacheAltMagic::MARSHALED_WKS:
      state = "serial";
      break;
    case CacheAltMagic::DEAD:
      state = "dead";
      break;
    }
    return "first alt=" + std::to_string(static_cast<int>(magic)) + "[" + state + "]";
  }
};

HttpAlternateCodec const the_codec;
} // namespace

CacheAlternateCodec const &
http_alternate_codec()
{
  return the_codec;
}

void
http_cache_init()
{
  cacheProcessor.set_alternate_codec(CACHE_FRAG_TYPE_HTTP, &the_codec);
}

HTTPInfo *
http_info(CacheAlternate *alternate)
{
  return reinterpret_cast<HTTPInfo *>(alternate);
}

CacheAlternate
http_alternate(HTTPInfo const &info)
{
  return {&the_codec, info.m_alt};
}

HTTPInfo *
cache_http_info(CacheVConnection *vc)
{
  return http_info(vc->get_alternate());
}

void
cache_set_http_info(CacheVConnection *vc, HTTPInfo *info)
{
  HTTPHdr   *response = info->response_get();
  MIMEField *field    = response->field_find(static_cast<std::string_view>(MIME_FIELD_CONTENT_LENGTH));
  bool const is_empty = (field && !field->value_get_int64()) || response->status_get() == HTTPStatus::NO_CONTENT;

  vc->set_alternate(http_alternate(*info), is_empty);
  info->clear();
}

void
http_cache_generate_key(HttpCacheKey *key, URL *url, bool ignore_query, cache_generation_t generation)
{
  key->hostname = url->host_get();
  url->hash_get(&key->hash, ignore_query, generation);
}

void
http_cache_generate_key92(HttpCacheKey *key, URL *url, bool ignore_query, cache_generation_t generation)
{
  key->hostname = url->host_get();
  url->hash_get92(&key->hash, ignore_query, generation);
}

void
HttpReadPolicy::reset(HTTPHdr const *request, HttpConfigAccessor const *params)
{
  _request.reset();
  if (request && request->valid()) {
    _request.copy_shallow(request);
  }
  _params = params;
}

int
HttpReadPolicy::select(std::span<CacheAlternate const> alternates)
{
  return HttpTransactCache::SelectFromAlternates(alternates, &_request, _params);
}

bool
HttpReadPolicy::can_select_block() const
{
  return HttpTransactCache::has_select_alt_hook();
}

bool
HttpReadPolicy::is_read_while_writer_enabled() const
{
  return _params->get_read_while_writer() != 0;
}

int
HttpReadPolicy::read_while_writer_max_retries() const
{
  return _params->get_read_while_writer_max_retries();
}

int
HttpReadPolicy::read_while_writer_retry_delay() const
{
  return _params->get_read_while_writer_retry_delay();
}

std::string
HttpReadPolicy::describe() const
{
  if (!_request.valid()) {
    return {};
  }
  HTTPHdr request;
  request.copy_shallow(&_request);
  return url_text(&request);
}
