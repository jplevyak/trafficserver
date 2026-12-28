/** @file

  Operations on cache documents (may also be called fragments).

  @par License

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

#include "P_CacheDoc.h"
#include "FragmentEngine.h"

#include "iocore/cache/CacheDefs.h"

#include "tscore/ink_hrtime.h"

#include <utility>

uint32_t
Doc::size_for(FragmentWrite const &write)
{
  return sizeof(Doc) + write.header_size + write.data_size;
}

void
Doc::init(FragmentWrite const &write)
{
  this->magic        = DOC_MAGIC;
  this->len          = size_for(write);
  this->total_len    = write.object_size;
  this->first_key    = write.object_key;
  this->key          = write.key;
  this->hlen         = write.header_size;
  this->doc_type     = write.type;
  this->v_major      = CACHE_DB_MAJOR_VERSION;
  this->v_minor      = CACHE_DB_MINOR_VERSION;
  this->unused       = 0; // force this for forward compatibility.
  this->sync_serial  = 0;
  this->write_serial = 0;
  this->checksum     = DOC_NO_CHECKSUM;
  if (write.pin_time) {
    this->pin(write.pin_time);
  } else {
    this->unpin();
  }
}

void
Doc::copy_from(FragmentWrite const &write)
{
  write.copy_header(this->hdr());
  write.copy_data(this->data());
}

void
Doc::describe(Ptr<IOBufferData> block, Fragment &fragment)
{
  Doc const *doc         = reinterpret_cast<Doc const *>(block->data());
  fragment.object_key    = doc->first_key;
  fragment.key           = doc->key;
  fragment.type          = static_cast<CacheFragType>(doc->doc_type);
  fragment.object_size   = doc->total_len;
  fragment.header_offset = sizeof(Doc);
  fragment.header_size   = doc->hlen;
  fragment.data_offset   = doc->prefix_len();
  fragment.data_size     = doc->data_len();
  fragment.block         = std::move(block);
}

bool
Doc::decode_alternates(Ptr<IOBufferData> const &block)
{
  Doc const *doc = reinterpret_cast<Doc const *>(block->data());
  Fragment   fragment;
  Doc::describe(block, fragment);
  return fragment.decode_alternates(ts::VersionNumber(doc->v_major, doc->v_minor));
}

void
Doc::calculate_checksum()
{
  this->checksum = 0;
  for (char *b = this->hdr(); b < reinterpret_cast<char *>(this) + this->len; b++) {
    this->checksum += *b;
  }
}

void
Doc::pin(std::uint32_t const pin_in_cache)
{
  // coverity[Y2K38_SAFETY:FALSE]
  this->pinned = static_cast<uint32_t>(ink_get_hrtime() / HRTIME_SECOND) + pin_in_cache;
}

void
Doc::unpin()
{
  this->pinned = 0;
}
