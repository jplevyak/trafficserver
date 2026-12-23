/** @file

  The alternates of a cached object.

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

#include "P_CacheArray.h"
#include "iocore/cache/CacheAlternate.h"

#include <span>

/// The alternates of an object, in the order they are stored.
struct CacheAlternateVector {
  CacheAlternateVector();
  ~CacheAlternateVector();

  int
  count() const
  {
    return xcount;
  }

  /** Put the handle @a alternate at @a idx, or at the end by default. Its metadata is not copied.
      @return The index it was put at.
   */
  int             insert(CacheAlternate const *alternate, int idx = CACHE_ALT_INDEX_DEFAULT);
  CacheAlternate *get(int idx);
  void            remove(int idx, bool destroy);
  void            clear(bool destroy = true);

  std::span<CacheAlternate const>
  view() const
  {
    return {data.data, static_cast<size_t>(xcount)};
  }

  int marshal_length() const;
  int marshal(char *buf, int length) const;

  /** Replace the alternates with those in an unmarshalled block, without copying them.
      @return The length of the block used. If it is not @a length the block is corrupt. It is -1, and the vector is empty,
      if an alternate is corrupt.
   */
  uint32_t attach(CacheAlternateCodec const &codec, char *buf, int length, RefCountObj *block_ptr = nullptr);

  CacheArray<CacheAlternate> data;
  int                        xcount = 0;
  Ptr<RefCountObj>           vector_buf;
};

inline CacheAlternate *
CacheAlternateVector::get(int idx)
{
  ink_assert(idx >= 0);
  ink_assert(idx < xcount);
  return &data[idx];
}
