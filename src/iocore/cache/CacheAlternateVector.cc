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

#include "P_CacheAlternateVector.h"
#include "P_CacheInternal.h"

static CacheAlternate default_alternate;

CacheAlternateVector::CacheAlternateVector() : data(&default_alternate, 4) {}

CacheAlternateVector::~CacheAlternateVector()
{
  for (int i = 0; i < xcount; i++) {
    data[i].destroy();
  }
  vector_buf.clear();
}

int
CacheAlternateVector::insert(CacheAlternate const *alternate, int index)
{
  if (index == CACHE_ALT_INDEX_DEFAULT) {
    index = xcount++;
  }

  data(index) = *alternate;
  return index;
}

void
CacheAlternateVector::remove(int idx, bool destroy)
{
  if (destroy) {
    data[idx].destroy();
  }

  for (; idx < (xcount - 1); idx++) {
    data[idx] = data[idx + 1];
  }

  xcount--;
}

void
CacheAlternateVector::clear(bool destroy)
{
  if (destroy) {
    for (int i = 0; i < xcount; i++) {
      data[i].destroy();
    }
  }
  xcount = 0;
  data.clear();
  vector_buf.clear();
}

int
CacheAlternateVector::marshal_length() const
{
  int length = 0;

  for (auto const &alternate : view()) {
    length += alternate.marshal_length();
  }

  return length;
}

int
CacheAlternateVector::marshal(char *buf, int length) const
{
  char *start = buf;

  ink_assert(!(((intptr_t)buf) & 3)); // buf must be aligned

  for (auto const &alternate : view()) {
    int tmp  = alternate.marshal(buf, length);
    length  -= tmp;
    buf     += tmp;
  }

  ts::Metrics::Counter::increment(cache_rsb.hdr_vector_marshal);
  ts::Metrics::Counter::increment(cache_rsb.hdr_marshal, xcount);
  ts::Metrics::Counter::increment(cache_rsb.hdr_marshal_bytes, buf - start);

  return buf - start;
}

uint32_t
CacheAlternateVector::attach(CacheAlternateCodec const &codec, char *buf, int length, RefCountObj *block_ptr)
{
  ink_assert(!(((intptr_t)buf) & 3)); // buf must be aligned

  char *start = buf;
  xcount      = 0;

  vector_buf = block_ptr;

  while (length - (buf - start) > codec.min_marshal_length()) {
    void *alt = nullptr;
    int   tmp = codec.attach(buf, length - (buf - start), &alt);
    if (tmp < 0) {
      Warning("CacheAlternateVector::attach: alternate %d, at byte %d of %d, is corrupt", xcount, static_cast<int>(buf - start),
              length);
      // The handles refer to the block, which owns what they refer to.
      this->clear(false);
      return static_cast<uint32_t>(-1);
    }
    buf += tmp;

    data(xcount) = CacheAlternate{&codec, alt};
    xcount++;
  }

  return buf - start;
}
