/** @file

  What a fragment is stored as.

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

#include "FragmentEngine.h"
#include "P_CacheAlternateVector.h"
#include "P_CacheDoc.h"
#include "P_CacheInternal.h"

#include <cstring>

uint32_t
FragmentWrite::doc_size() const
{
  return sizeof(Doc) + header_size + data_size;
}

void
FragmentWrite::copy_to(Doc *doc) const
{
  doc->magic        = DOC_MAGIC;
  doc->len          = this->doc_size();
  doc->total_len    = object_size;
  doc->first_key    = object_key;
  doc->key          = key;
  doc->hlen         = header_size;
  doc->doc_type     = type;
  doc->v_major      = CACHE_DB_MAJOR_VERSION;
  doc->v_minor      = CACHE_DB_MINOR_VERSION;
  doc->unused       = 0; // force this for forward compatibility.
  doc->sync_serial  = 0;
  doc->write_serial = 0;
  doc->checksum     = DOC_NO_CHECKSUM;
  if (pin_time) {
    doc->pin(pin_time);
  } else {
    doc->unpin();
  }
  if (alternates) {
    ink_assert(alternates->count() > 0);
    ink_assert(!(reinterpret_cast<uintptr_t>(doc->hdr()) & (sizeof(uint64_t) - 1)));
    [[maybe_unused]] int const nbytes = alternates->marshal(doc->hdr(), header_size);
    ink_assert(nbytes == static_cast<int>(header_size));
  } else if (header_size) {
    std::memcpy(doc->hdr(), header, header_size);
  }
  if (data_size) {
    doc->set_data(data_size, data.get(), data_offset);
  }
}
