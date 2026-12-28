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

#include "StripeInbox.h"
#include "P_CacheInternal.h"
#include "StripeSM.h"

void
StripeInbox::leave(CacheKey const &object_key, std::initializer_list<FragmentChange> changes, FragmentMoveListener const *listener)
{
  {
    std::lock_guard lock{_mutex};
    for (FragmentChange change : changes) {
      ink_assert(!change.needs_old);
      // With the lock, so that a head that is moved after this is found here by head_moved().
      for (FragmentRef *ref : {&change.ref, &change.old}) {
        if (listener && *ref) {
          *ref = listener->current(object_key, *ref);
        }
      }
      _changes.push_back(change);
    }
    _has_changes.store(true, std::memory_order_relaxed);
    // Last, as one that sees this then takes the stripe lock and has to find the rest.
    for (FragmentChange const &change : changes) {
      _n_changes_of[_index_of(change.key)].fetch_add(1, std::memory_order_release);
    }
  }
  _collector.start();
}

void
StripeInbox::head_moved(FragmentRef from, FragmentRef to)
{
  std::lock_guard lock{_mutex};
  for (FragmentChange &change : _changes) {
    for (FragmentRef *ref : {&change.ref, &change.old}) {
      if (*ref == from) {
        *ref = to;
      }
    }
  }
}

void
StripeInbox::_make_changes(StripeSM *stripe)
{
  ink_assert(stripe->mutex->thread_holding == this_ethread());
  ink_assert(_taken.empty());
  {
    std::lock_guard lock{_mutex};
    _taken.swap(_changes);
    _has_changes.store(false, std::memory_order_relaxed);
  }
  for (FragmentChange const &change : _taken) {
    stripe->stripe_engine.make_change(change);
    // After the change, as one that sees this looks at the directory without the lock.
    _n_changes_of[_index_of(change.key)].fetch_sub(1, std::memory_order_release);
  }
  _taken.clear();
}

StripeInbox::Collector::Collector(StripeSM *stripe) : Continuation(new_ProxyMutex()), _stripe(stripe)
{
  SET_HANDLER(&Collector::_collect);
}

void
StripeInbox::Collector::start()
{
  // The load saves most callers a write to memory that all share.
  if (!_is_started.load() && !_is_started.exchange(true)) {
    eventProcessor.schedule_in(this, HRTIME_MSECONDS(cache_config_mutex_retry_delay));
  }
}

int
StripeInbox::Collector::_collect(int /* event ATS_UNUSED */, void * /* data ATS_UNUSED */)
{
  // First, so that what is left from here on is either seen below or starts this again.
  _is_started.exchange(false);
  STRIPE_TRY_LOCK(lock, _stripe, this_ethread());
  if (!lock.is_locked()) {
    this->start();
  }
  return EVENT_DONE;
}
