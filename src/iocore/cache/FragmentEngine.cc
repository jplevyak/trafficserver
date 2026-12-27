/** @file

  What a fragment is stored as.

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

#include "FragmentEngine.h"
#include "P_CacheAlternateVector.h"
#include "P_CacheInternal.h"

#include "tscore/Diags.h"

#include <algorithm>
#include <cstring>
#include <limits>

bool
Fragment::load_alternates(CacheAlternateVector &alternates, RefCountObj *owner) const
{
  CacheAlternateCodec const *codec = alternate_codec(type);
  return codec && alternates.attach(*codec, this->header(), header_size, owner) == header_size;
}

bool
Fragment::decode_alternates(ts::VersionNumber const &version) const
{
  CacheAlternateCodec const *codec = alternate_codec(type);
  ink_release_assert(codec != nullptr);

  // header_size is unsigned and the walk below is not. Narrowing a header length this large would
  // make the walk negative, skipping it and reporting success on a block nothing decoded.
  if (header_size > static_cast<uint32_t>(std::numeric_limits<int>::max())) {
    Warning("Fragment::decode_alternates: header length %u exceeds the maximum - corrupt cache entry", header_size);
    return false;
  }

  char *tmp = this->header();
  int   len = header_size;
  while (len > 0) {
    // The decoders read the alt header before they check any length, so a tail too short
    // to hold one has to be rejected here rather than passed down.
    if (len < codec->min_marshal_length()) {
      Warning("Fragment::decode_alternates: header block ends mid alternate - corrupt cache entry");
      return false;
    }
    int r = codec->unmarshal(tmp, len, version, block.get());

    if (r < 0) {
      ink_assert(!"Fragment::decode_alternates: unmarshal failed");
      return false;
    }
    len -= r;
    tmp += r;
  }
  return true;
}

void
FragmentWrite::copy_header(char *to) const
{
  if (alternates) {
    ink_assert(alternates->count() > 0);
    ink_assert(!(reinterpret_cast<uintptr_t>(to) & (sizeof(uint64_t) - 1)));
    [[maybe_unused]] int const nbytes = alternates->marshal(to, header_size);
    ink_assert(nbytes == static_cast<int>(header_size));
  } else if (header_size) {
    std::memcpy(to, header, header_size);
  }
}

void
FragmentWrite::copy_data(char *to) const
{
  int64_t skip = data_offset;
  int64_t left = data_size;
  for (IOBufferBlock const *b = data.get(); b && left > 0; b = b->next.get()) {
    int64_t const size = b->_end - b->_start;
    if (skip >= size) {
      skip -= size;
      continue;
    }
    int64_t const n = std::min(left, size - skip);
    std::memcpy(to, b->_start + skip, n);
    to   += n;
    left -= n;
    skip  = 0;
  }
}
