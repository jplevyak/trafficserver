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

#pragma once

#include "iocore/cache/Cache.h"
#include "iocore/cache/CacheAlternate.h"
#include "iocore/cache/CacheReadPolicy.h"
#include "proxy/hdrs/HTTP.h"
#include "proxy/http/HttpConfigAccessor.h"

using CacheHTTPInfo = HTTPInfo;

/// Tell the cache how HTTP alternates are stored. Call this before the cache starts.
void http_cache_init();

/// The codec for HTTP alternates, whose handles are @c HTTPCacheAlt pointers.
CacheAlternateCodec const &http_alternate_codec();

/** View an HTTP alternate as an HTTPInfo.

    @return @a alternate itself, so the view becomes invalid when the alternate is cleared.
 */
HTTPInfo *http_info(CacheAlternate *alternate);

/// A handle to the metadata @a info refers to.
CacheAlternate http_alternate(HTTPInfo const &info);

/// The alternate a VConnection reads or writes. It becomes invalid when the VConnection is closed.
HTTPInfo *cache_http_info(CacheVConnection *vc);

/** Set the metadata of the alternate a VConnection writes. Call this before writing the body.

    @param[in] vc The write, or a scan that is to update the object.
    @param[in,out] info The metadata, which the VConnection takes over. This is cleared.
 */
void cache_set_http_info(CacheVConnection *vc, HTTPInfo *info);

/// Get the key of the object for @a url.
void http_cache_generate_key(HttpCacheKey *key, URL *url, bool ignore_query = false, cache_generation_t generation = -1);

/// Get the key ATS 9.2 stored the object for @a url with. See @c proxy.config.http.cache.try_compat_key_read.
void http_cache_generate_key92(HttpCacheKey *key, URL *url, bool ignore_query = false, cache_generation_t generation = -1);

/// Reads the alternate that best matches a client request.
class HttpReadPolicy : public CacheReadPolicy
{
public:
  HttpReadPolicy() = default;

  /** @param[in] request The request to match. Its headers must stay valid as long as this is used.
      @param[in] params The configuration to match with, which must stay valid as long as this is used.
   */
  HttpReadPolicy(HTTPHdr const *request, HttpConfigAccessor const *params) { reset(request, params); }

  HttpReadPolicy(HttpReadPolicy const &)            = delete;
  HttpReadPolicy &operator=(HttpReadPolicy const &) = delete;

  void reset(HTTPHdr const *request, HttpConfigAccessor const *params);

  int         select(std::span<CacheAlternate const> alternates) override;
  bool        can_select_block() const override;
  bool        is_read_while_writer_enabled() const override;
  int         read_while_writer_max_retries() const override;
  int         read_while_writer_retry_delay() const override;
  std::string describe() const override;

private:
  HTTPHdr                   _request;
  HttpConfigAccessor const *_params = nullptr;
};
