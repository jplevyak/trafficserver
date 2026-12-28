/** @file

  Changes to the directory that wait for the lock of a stripe.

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

#include <array>
#include <atomic>
#include <initializer_list>
#include <mutex>
#include <vector>

class StripeSM;

/** Changes to the directory of a stripe, from those that found its lock busy.

    To wait for the lock costs a few milliseconds, in which an object stays open, though the change itself is short. So it is
    left here instead, and whoever has the lock makes it. That is before anything is looked up with the lock, and a lookup without
    the lock asks may_change() first. So a change counts from when it is left here, and who left it can go.

    A fragment to be stored is not left here. Its writer has to be told when that is done, and to wake another thread costs more
    than to try again.

    The lock of this is taken after that of the stripe, and before that of the open directory.
 */
class StripeInbox
{
public:
  explicit StripeInbox(StripeSM *stripe) : _collector(stripe) {}

  /** Leave changes to the directory, which are made all in one step. None can have @c needs_old.

      @param[in] object_key What the head of the object is found by.
      @param[in] changes In the order that they are to be made.
      @param[in] listener Tells what a head is by now. It can be @c nullptr.
   */
  void leave(CacheKey const &object_key, std::initializer_list<FragmentChange> changes, FragmentMoveListener const *listener);

  /// Whether a change for @a key, or for some other keys, has yet to be made. If so then only the stripe lock can tell what is
  /// there.
  bool
  may_change(CacheKey const &key) const
  {
    return _n_changes_of[_index_of(key)].load(std::memory_order_acquire) != 0;
  }

  /// A head was moved. The caller has the stripe lock, and has told the listener.
  void head_moved(FragmentRef from, FragmentRef to);

  /// Make the changes that are here. The caller has the stripe lock.
  void
  make_changes(StripeSM *stripe)
  {
    if (_has_changes.load(std::memory_order_acquire)) {
      this->_make_changes(stripe);
    }
  }

private:
  /// Sees to it that nothing stays here for long, as others can have the lock without looking here before they let go of it.
  class Collector : public Continuation
  {
  public:
    explicit Collector(StripeSM *stripe);
    /// Look here after a while, unless that is to be done already.
    void start();

  private:
    int _collect(int event, void *data);

    StripeSM         *_stripe;
    std::atomic<bool> _is_started{false};
  };

  static constexpr unsigned N_COUNTS = 1024;

  static unsigned
  _index_of(CacheKey const &key)
  {
    return key.slice32(1) % N_COUNTS;
  }

  void _make_changes(StripeSM *stripe);

  std::mutex                  _mutex;
  std::vector<FragmentChange> _changes; ///< Not made yet, in order. Protected by @c _mutex.
  std::vector<FragmentChange> _taken;   ///< Being made. Protected by the stripe lock.
  std::atomic<bool>           _has_changes{false};
  Collector                   _collector;

  std::array<std::atomic<uint32_t>, N_COUNTS> _n_changes_of{}; ///< For the keys that have each _index_of().
};
