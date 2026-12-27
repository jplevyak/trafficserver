/** @file

  The fragments that are stored in a stripe.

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

#include "FragmentEngine.h"
#include "P_CacheDir.h"

class StripeSM;

/** Stores fragments in a stripe of a disk, with its directory, RAM cache and write buffer.

    It takes the stripe lock itself, and only when it must.
 */
class StripeEngine final : public FragmentEngine
{
public:
  /// Where a search for a fragment has got to.
  struct Search {
    enum class Next {
      FIND,    ///< Look for the next entry.
      LOADED,  ///< @c buf has been read from disk.
      CHECK,   ///< @c buf can be compared to what was asked for.
      CORRUPT, ///< @c buf is not a document, so remove its entry.
    };

    Dir               dir;
    Dir const        *last_collision = nullptr;
    Next              next           = Next::FIND;
    int               restarts       = 0;
    Ptr<IOBufferData> buf;
    size_t            nbytes = 0; ///< The size of what was read to @c buf.

    Search() { dir_clear(&dir); }
  };

  explicit StripeEngine(StripeSM *stripe) : _stripe(stripe) {}

  bool try_read(FragmentRead &read) override;
  bool read(FragmentRead &read) override;
  void cancel(FragmentRead &read) override;
  void remove(CacheKey const &key, FragmentRef ref) override;
  void keep(FragmentRef ref) override;
  void release(FragmentRef ref) override;

  /// Continue a search from any point, otherwise as read().
  bool resume(FragmentRead &read, Search &&search);

  static FragmentRef ref_to(Dir const &dir);
  static Dir         entry_of(FragmentRef ref);

private:
  class Load;
  enum class Step { DONE, STRIPE_BUSY, NEEDS_DISK };

  Step _advance(FragmentRead &read, Search &search);
  bool _can_check(FragmentRead const &read, Search &search) const;
  bool _is_right(FragmentRead const &read, Search &search) const;
  bool _load_from_memory(FragmentRead &read, Search &search);

  template <typename F> void _with_lock(F f);

  StripeSM *_stripe;
};

/** Decode the alternates of a document from a compressed RAM cache, which has them as they are on disk.

    @return @c false if the document is corrupt.
 */
bool decode_ram_copy(struct Doc *doc, Ptr<IOBufferData> &buf);

/** Check a document that was read, decode its alternates, and add it to the RAM cache.

    A document that is not good is marked as corrupt. The caller has the stripe lock.

    @param[in] key What was looked for.
    @param[in] nbytes How much was read.
    @param[in] object_size The size of the object, or 0 if it is not known.
    @param[in] is_from_memory Whether it was in the RAM cache already.
    @param[in] is_for_client Whether it was read for a client, so may be again.
 */
void digest_fragment(StripeSM *stripe, Dir const &dir, CacheKey const &key, size_t nbytes, Ptr<IOBufferData> &buf,
                     uint64_t object_size, bool is_from_memory, bool is_for_client);
