/** @file

  The fragments that are stored in a stripe.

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

#pragma once

#include "FragmentEngine.h"
#include "P_CacheDir.h"

#include "iocore/eventsystem/Continuation.h"

class StripeSM;
struct Doc;

/** A fragment on its way to the write buffer of a stripe.

    It is either a new one or one that is moved so that it is not overwritten. That has an evacuator, which owns this. The
    stripe lock protects it while it is queued.
 */
class StripeWrite final : public Continuation
{
public:
  StripeWrite() : Continuation(nullptr) {}
  /// Deletes itself once the writer has been told.
  StripeWrite(StripeSM *stripe, FragmentWrite *write);

  /** Queue the fragment, and write what is queued if the stripe can.

      @return @c true if it is done, and then the writer has yet to be told.
   */
  bool start();

  /** Copy the fragment to the space that it has in the write buffer.

      The stripe only makes the space with its lock, as a copy takes far longer than all else that the lock is held for. So this
      must be called before the writer is told, and where possible without that lock. It does nothing if there is no copy to make.
   */
  void copy_to_write_buffer();

  /// Give the answer to the writer.
  void answer();

  FragmentWrite    *write     = nullptr;
  Continuation     *evacuator = nullptr; ///< Is told when this is copied, if there is no @c write.
  Ptr<IOBufferData> copy;                ///< The fragment, if there is no @c write.
  uint32_t          size   = 0;          ///< Rounded, as it takes up in the stripe.
  uint32_t          serial = 0;          ///< The write of the stripe that it is part of.
  Dir               dir;                 ///< Where it was put. Until then, for one that is moved, where it was.
  Doc              *doc       = nullptr; ///< What copy_to_write_buffer() has yet to fill in, if it has to.
  bool              has_space = false;   ///< In the write buffer.

private:
  /// What start() does once this counts as backlog, and again until it gets the stripe lock. Returns the same.
  bool _queue();

  int _retry(int event, void *data);
  int _done(int event, void *data);

  StripeSM *_stripe = nullptr;
};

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

  /// @a listener can be @c nullptr.
  StripeEngine(StripeSM *stripe, FragmentMoveListener *listener) : _stripe(stripe), _listener(listener) {}

  bool          try_read(FragmentRead &read) override;
  bool          read(FragmentRead &read) override;
  void          cancel(FragmentRead &read) override;
  int64_t       capacity() const override;
  int64_t       bytes_used() const override;
  bool          has_failed() const override;
  void          close() override;
  FragmentSizes sizes() const override;
  bool          store(FragmentWrite &write) override;
  PublishStatus publish(CacheKey const &object_key, std::initializer_list<FragmentChange> changes) override;
  bool          is_behind() const override;
  void          remove(CacheKey const &key, FragmentRef ref) override;
  bool          may_have(CacheKey const &key) override;
  bool          next(FragmentScan &scan) override;
  void          cancel(FragmentScan &scan) override;
  void          keep(FragmentRef ref) override;
  void          release(FragmentRef ref) override;
  bool          is_locked_here() const override;

  /// Continue a search from any point, otherwise as read().
  bool resume(FragmentRead &read, Search &&search);

  /// The head for @a key has been moved, and its entry changed.
  void tell_moved(CacheKey const &key, Dir const &from, Dir const &to);

  /// Refs to the same fragment are equal, wherever in the directory @a dir is from.
  static FragmentRef ref_to(Dir const &dir);
  static Dir         entry_of(FragmentRef ref);

private:
  class Load;
  class Walk;
  enum class Step { DONE, STRIPE_BUSY, NEEDS_DISK };

  Step _advance(FragmentRead &read, Search &search);
  bool _can_check(FragmentRead const &read, Search &search) const;
  bool _is_right(FragmentRead const &read, Search &search) const;
  bool _load_from_memory(FragmentRead &read, Search &search);

  template <typename F> void _with_lock(F f);

  StripeSM             *_stripe;
  FragmentMoveListener *_listener;
};

/** Check a document that was read, decode its alternates, and add it to the RAM cache.

    A document that is not good is marked as corrupt. The caller has the stripe lock.

    @param[in] stripe Where it was read from.
    @param[in] dir Its entry.
    @param[in] key What was looked for.
    @param[in] nbytes How much was read.
    @param[in,out] buf The document, which is changed in place.
    @param[in] object_size The size of the object, or 0 if it is not known.
    @param[in] is_from_memory Whether it was in the RAM cache already.
    @param[in] is_for_client Whether it was read for a client, so may be again.
 */
void digest_fragment(StripeSM *stripe, Dir const &dir, CacheKey const &key, size_t nbytes, Ptr<IOBufferData> &buf,
                     uint64_t object_size, bool is_from_memory, bool is_for_client);
