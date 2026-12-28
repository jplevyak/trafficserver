/** @file

  Unit tests for finding out without the stripe lock that there is nothing to read.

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

#include "main.h"
#include "stripe_lock_holder.h"
#include "test_doubles.h"

#include "../P_CacheInternal.h"

#include <catch2/generators/catch_generators.hpp>

#include <atomic>
#include <chrono>
#include <memory>
#include <thread>
#include <utility>
#include <vector>

// Required by main.h
int  cache_vols           = 1;
bool reuse_existing_cache = false;

namespace
{
/// A stripe outside the cache, with one directory segment, so that every change is to the segment that is read.
struct TestStripe {
  CacheVol  vol;
  CacheDisk disk;
  StripeSM  sm{prepared(disk), 12800, 0};

  TestStripe()
  {
    for (CacheStatsBlock *rsb : {&cache_rsb, &vol.vol_rsb}) {
      rsb->direntries_used        = ts::Metrics::Gauge::createPtr("unit_test.direntries.used");
      rsb->directory_collision    = ts::Metrics::Counter::createPtr("unit_test.directory_collision");
      rsb->stripe_lock_contention = ts::Metrics::Counter::createPtr("unit_test.stripe.lock_contention");
    }
    sm.cache_vol = &vol;
    sm.clear_dir();
    // Makes the entries from entry() valid, and those from stale_entry() not.
    sm.directory.header->agg_pos = sm.directory.header->write_pos += 8 * CACHE_BLOCK_SIZE;
    sm.publish_position();
    REQUIRE(sm.directory.segments == 1);
  }

  static CacheDisk *
  prepared(CacheDisk &d)
  {
    init_disk(d);
    return &d;
  }

  Dir
  entry(int64_t offset = 1) const
  {
    Dir dir;
    dir_set_offset(&dir, offset);
    dir_set_phase(&dir, sm.directory.header->phase);
    return dir;
  }

  Dir
  stale_entry() const
  {
    return entry(1000);
  }
};

/// A key for a bucket, where @a tag is what its directory entry is known by.
CacheKey
key_for(TestStripe const &stripe, uint32_t bucket, uint32_t tag, uint32_t writer_index = 0)
{
  ink_release_assert(bucket < stripe.sm.directory.buckets);
  CacheKey key;
  key.u32[0] = 0;
  key.u32[1] = bucket;
  key.u32[2] = tag;
  key.u32[3] = writer_index;
  return key;
}

/// Looks for an object as a reader does: for a writer before and after the directory entry.
Presence
look_up(StripeSM const &stripe, CacheKey const &key, Dir *found)
{
  uint64_t const writers = stripe.open_dir.writers_of(key);
  if (OpenDir::is_any(writers)) {
    return Presence::UNKNOWN;
  }
  Presence const presence = stripe.find_entry(&key, found);
  return presence == Presence::ABSENT && stripe.open_dir.writers_of(key) != writers ? Presence::UNKNOWN : presence;
}

bool
is_absent(StripeSM const &stripe, CacheKey const &key)
{
  Dir found;
  return look_up(stripe, key, &found) == Presence::ABSENT;
}

/// A stripe that is never freed, as it can still look at its inbox after a test that has left something there.
TestStripe &
kept_stripe()
{
  static std::vector<TestStripe *> &all = *new std::vector<TestStripe *>;
  return *all.emplace_back(new TestStripe);
}

/// The entry as the directory has it for @a key.
Dir
tagged(Dir entry, CacheKey const &key)
{
  dir_set_tag(&entry, DIR_MASK_TAG(key.slice32(2)));
  return entry;
}

/// Where what is found by @a key is. The caller has the stripe lock.
std::vector<int64_t>
entries_of(StripeSM &stripe, CacheKey const &key)
{
  std::vector<int64_t> offsets;
  Dir                  entry;
  Dir const           *last = nullptr;
  while (stripe.directory.probe(&key, &stripe, &entry, &last)) {
    offsets.push_back(dir_offset(&entry));
  }
  return offsets;
}

/// Something that can have an object open for writing.
class Writer
{
public:
  Writer(StripeSM &stripe, CacheKey const &key) : _stripe(stripe)
  {
    _vc.stripe    = &stripe;
    _vc.mutex     = new_ProxyMutex();
    _vc.first_key = key;
  }

  void
  open()
  {
    SCOPED_MUTEX_LOCK(own_lock, _vc.mutex, this_ethread());
    OpenDir::Lock lock{_stripe.open_dir, _vc.first_key};
    ink_release_assert(_stripe.open_dir.open_write(&_vc, true, 10));
  }

  void
  close()
  {
    SCOPED_MUTEX_LOCK(own_lock, _vc.mutex, this_ethread());
    _stripe.close_write(&_vc);
  }

private:
  StripeSM &_stripe;
  FakeVC    _vc;
};

} // namespace

TEST_CASE("A key with nothing stored or being written is absent")
{
  TestStripe     stripe;
  StripeSM      &sm  = stripe.sm;
  Directory     &dir = sm.directory;
  CacheKey const key = key_for(stripe, 3, 0x123, 7);
  Dir const      entry{stripe.entry()};
  SCOPED_MUTEX_LOCK(lock, sm.mutex, this_ethread());

  REQUIRE(is_absent(sm, key));

  SECTION("until it has an entry, and after that is removed")
  {
    dir.insert(&key, &sm, &entry);
    CHECK(!is_absent(sm, key));
    dir.remove(&key, &sm, &entry);
    CHECK(is_absent(sm, key));
  }

  SECTION("unless its entry is far along the chain")
  {
    for (uint32_t i = 0; i < 20; ++i) {
      CacheKey const other = key_for(stripe, 3, 0x200 + i);
      dir.insert(&other, &sm, &entry);
    }
    CHECK(is_absent(sm, key));
    dir.insert(&key, &sm, &entry);
    CHECK(!is_absent(sm, key));
  }

  SECTION("while there are entries in other buckets and with other tags")
  {
    CacheKey const other_bucket = key_for(stripe, 4, 0x123);
    CacheKey const other_tag    = key_for(stripe, 3, 0x124);
    dir.insert(&other_bucket, &sm, &entry);
    dir.insert(&other_tag, &sm, &entry);
    CHECK(is_absent(sm, key));
  }

  SECTION("unless a stale entry could be for it, as the lock is needed to know that it is stale")
  {
    Dir const stale{stripe.stale_entry()};
    REQUIRE(!sm.dir_valid(&stale));
    dir.insert(&key, &sm, &stale);
    CHECK(!is_absent(sm, key));
    dir.cleanup(&sm);
    CHECK(is_absent(sm, key));
  }

  SECTION("unless it is being written, until the last writer is done")
  {
    Writer first{sm, key}, second{sm, key};
    first.open();
    CHECK(!is_absent(sm, key));
    second.open();
    first.close();
    CHECK(!is_absent(sm, key));
    second.close();
    CHECK(is_absent(sm, key));
  }

  SECTION("unless it was written since the reader looked for writers, though that writer has left")
  {
    uint64_t const before = sm.open_dir.writers_of(key);
    Writer         writer{sm, key};
    writer.open();
    writer.close();
    CHECK(!OpenDir::is_any(sm.open_dir.writers_of(key)));
    CHECK(sm.open_dir.writers_of(key) != before);
    CHECK(is_absent(sm, key));
  }

  SECTION("whatever is being written, if that is counted elsewhere")
  {
    Writer writer{sm, key_for(stripe, 3, 0x123, 8)};
    writer.open();
    CHECK(is_absent(sm, key));
    writer.close();
  }

  SECTION("unless the segment is changing, which may be in several steps")
  {
    {
      Directory::Change outer{dir.versions[0]};
      CHECK(!is_absent(sm, key));
      {
        Directory::Change inner{dir.versions[0]};
        CHECK(!is_absent(sm, key));
      }
      CHECK(!is_absent(sm, key));
    }
    CHECK(is_absent(sm, key));
  }

  SECTION("unless the chain can not be followed")
  {
    for (uint32_t i = 0; i < 3; ++i) {
      CacheKey const other = key_for(stripe, 3, 0x200 + i);
      dir.insert(&other, &sm, &entry);
    }
    Dir *seg  = dir.get_segment(0);
    Dir *last = dir_bucket(3, seg);
    while (dir_next(last)) {
      last = next_dir(last, seg);
    }
    bool const    is_loop = GENERATE(true, false); // otherwise a link to past the end of the segment
    int64_t const next    = is_loop ? dir_to_offset(last, seg) : static_cast<int64_t>(dir.buckets * DIR_DEPTH);
    CAPTURE(next);
    REQUIRE(next <= UINT16_MAX);
    dir_set_next(last, next);
    CHECK(!is_absent(sm, key));
    dir_set_next(last, 0);
  }
}

TEST_CASE("A writer replaces the head that it read, whatever has become of that")
{
  TestStripe        stripe;
  StripeSM         &sm        = stripe.sm;
  Directory        &dir       = sm.directory;
  FragmentEngine   &fragments = *sm.fragments;
  CacheKey const    key       = key_for(stripe, 3, 0x123, 7);
  CacheKey const    body      = key_for(stripe, 4, 0x124, 7);
  Dir const         old_entry{stripe.entry(1)}, moved_entry{stripe.entry(2)}, new_entry{stripe.entry(3)};
  FragmentRef const old_head = StripeEngine::ref_to(old_entry), new_head = StripeEngine::ref_to(new_entry);

  auto const entries_of = [&](CacheKey const &k) {
    SCOPED_MUTEX_LOCK(lock, sm.mutex, this_ethread());
    return ::entries_of(sm, k);
  };
  auto const change = [&](auto f) {
    SCOPED_MUTEX_LOCK(lock, sm.mutex, this_ethread());
    f();
  };
  using Offsets = std::vector<int64_t>;

  Writer writer{sm, key};
  writer.open();
  change([&] { dir.insert(&key, &sm, &old_entry); });

  SECTION("it is there")
  {
    CHECK(fragments.publish(key, {
                                   {key, new_head, old_head, true},
                                   {body, old_head}
    }) == PublishStatus::DONE);
    CHECK(entries_of(key) == Offsets{3});
    CHECK(entries_of(body) == Offsets{1});
  }

  SECTION("it was moved")
  {
    change([&] {
      REQUIRE(dir.overwrite(&key, &sm, &moved_entry, &old_entry));
      sm.stripe_engine.tell_moved(key, old_entry, moved_entry);
    });
    CHECK(fragments.publish(key, {
                                   {key, new_head, old_head, true},
                                   {body, old_head}
    }) == PublishStatus::DONE);
    CHECK(entries_of(key) == Offsets{3});
    CHECK(entries_of(body) == Offsets{2});
  }

  SECTION("it is gone")
  {
    change([&] { dir.remove(&key, &sm, &old_entry); });
    CHECK(fragments.publish(key, {
                                   {key, new_head, old_head, true},
                                   {body, old_head}
    }) == PublishStatus::REFUSED);
    CHECK(entries_of(key).empty());
    CHECK(entries_of(body).empty());
    CHECK(fragments.publish(key, {
                                   {key, new_head, old_head}
    }) == PublishStatus::DONE);
    CHECK(entries_of(key) == Offsets{3});
  }

  SECTION("it is to be removed")
  {
    CHECK(fragments.publish(key, {
                                   {key, {}, old_head, true}
    }) == PublishStatus::DONE);
    CHECK(entries_of(key).empty());
    CHECK(fragments.publish(key, {
                                   {key, {}, old_head, true}
    }) == PublishStatus::REFUSED);
  }

  writer.close();
}

constexpr bool IS_MOVED     = true; ///< The old head is moved after the change was made.
constexpr bool IS_NOT_MOVED = false;

struct BusyCase {
  char const          *description;  ///< What the case exercises.
  bool                 needs_old;    ///< Whether the change is only to be made if the old head is there.
  bool                 is_moved;     ///< Whether that is moved before anyone looks.
  PublishStatus        status;       ///< The answer while another thread has the stripe lock.
  std::vector<int64_t> head_offsets; ///< What is found by the key of the object after that.
  std::vector<int64_t> body_offsets; ///< What is found by the key of the body that was in the old head.
};

TEST_CASE("A change that is made while the stripe is busy counts at once")
{
  constexpr bool NEEDS_OLD = true;
  constexpr bool TAKES_ANY = false;

  auto const test = GENERATE(values<BusyCase>({
    {"it is there",                TAKES_ANY, IS_NOT_MOVED, PublishStatus::DONE, {3}, {1}},
    {"it is moved after that",     TAKES_ANY, IS_MOVED,     PublishStatus::DONE, {3}, {2}},
    {"it has to be there",         NEEDS_OLD, IS_NOT_MOVED, PublishStatus::BUSY, {1}, {} },
    {"it has to be, and is moved", NEEDS_OLD, IS_MOVED,     PublishStatus::BUSY, {2}, {} },
  }));
  CAPTURE(test.description);

  TestStripe       &stripe = kept_stripe();
  StripeSM         &sm     = stripe.sm;
  CacheKey const    key    = key_for(stripe, 3, 0x123, 7);
  CacheKey const    body   = key_for(stripe, 4, 0x124, 7);
  Dir const         old_entry{stripe.entry(1)}, moved_entry{stripe.entry(2)}, new_entry{stripe.entry(3)};
  FragmentRef const old_head = StripeEngine::ref_to(old_entry), new_head = StripeEngine::ref_to(new_entry);
  Writer            writer{sm, key};
  Dir               found;

  {
    SCOPED_MUTEX_LOCK(lock, sm.mutex, this_ethread());
    sm.directory.insert(&key, &sm, &old_entry);
  }
  writer.open();
  // The stripe is not to look at its inbox before this test does.
  int const delay = std::exchange(cache_config_mutex_retry_delay, 1000);
  {
    StripeLockHolder holder(sm.mutex.get());
    REQUIRE(holder.held());
    CHECK(sm.fragments->publish(key, {
                                       {key, new_head, old_head, test.needs_old},
                                       {body, old_head}
    }) == test.status);
    cache_config_mutex_retry_delay = delay;
    // The writer is free to go, and then nothing but the entry leads to the object.
    writer.close();
    if (test.status == PublishStatus::DONE) {
      CHECK(look_up(sm, key, &found) == Presence::UNKNOWN);
      CHECK(look_up(sm, body, &found) == Presence::UNKNOWN);
    } else {
      CHECK(look_up(sm, key, &found) == Presence::FOUND);
      CHECK(look_up(sm, body, &found) == Presence::ABSENT);
    }
  }
  if (test.is_moved) {
    // As evacuation does, with a lock that does not make the change first.
    SCOPED_MUTEX_LOCK(lock, sm.mutex, this_ethread());
    REQUIRE(sm.directory.overwrite(&key, &sm, &moved_entry, &old_entry));
    sm.stripe_engine.tell_moved(key, old_entry, moved_entry);
  }
  {
    SCOPED_MUTEX_LOCK(lock, sm.mutex, this_ethread());
    sm.inbox.make_changes(&sm);
    CHECK(entries_of(sm, key) == test.head_offsets);
    CHECK(entries_of(sm, body) == test.body_offsets);
  }
  REQUIRE(look_up(sm, key, &found) == Presence::FOUND);
  CHECK(dir_offset(&found) == test.head_offsets.front());
}

TEST_CASE("A change that waits for the lock is made though nobody else uses the stripe")
{
  TestStripe    &stripe = kept_stripe();
  StripeSM      &sm     = stripe.sm;
  CacheKey const key    = key_for(stripe, 3, 0x123, 7);
  Dir            found;
  {
    StripeLockHolder holder(sm.mutex.get());
    REQUIRE(holder.held());
    REQUIRE(sm.fragments->publish(key, {
                                         {key, StripeEngine::ref_to(stripe.entry(3))}
    }) == PublishStatus::DONE);
    // Long enough for the stripe to look, and find that it cannot.
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    CHECK(sm.inbox.may_change(key));
  }
  for (int i = 0; i < 1000 && sm.inbox.may_change(key); ++i) {
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
  }
  REQUIRE(look_up(sm, key, &found) == Presence::FOUND);
  CHECK(dir_offset(&found) == 3);
}

// Each thread replaces the head of its own object, while another moves them all and keeps the lock busy.
TEST_CASE("A writer finds its own change and nothing else, whoever makes it")
{
  constexpr int      WRITERS  = 4;
  constexpr int64_t  VERSIONS = 500; ///< Each has two places, and is moved from the first to the second.
  constexpr uint32_t TAG      = 0x100;
  constexpr auto     DURATION = std::chrono::seconds(2);

  TestStripe &stripe = kept_stripe();
  StripeSM   &sm     = stripe.sm;
  {
    SCOPED_MUTEX_LOCK(lock, sm.mutex, this_ethread());
    sm.directory.header->agg_pos = sm.directory.header->write_pos += 2 * (VERSIONS + 1) * CACHE_BLOCK_SIZE;
    sm.publish_position();
  }
  std::atomic<bool>    is_done{false};
  std::atomic<int64_t> n_wrong{0}, n_left{0}, n_checked{0}, n_moved{0};
  auto const           place_of   = [](int64_t version) { return 1 + 2 * (version % VERSIONS); };
  auto const           is_version = [&](Dir const &entry, int64_t version) {
    return dir_offset(&entry) == place_of(version) || dir_offset(&entry) == place_of(version) + 1;
  };

  std::vector<std::thread> threads;
  threads.reserve(WRITERS + 1);
  for (int i = 0; i < WRITERS; ++i) {
    threads.emplace_back([&, key = key_for(stripe, i % 2, TAG + i, i)] {
      auto thread = std::make_unique<EThread>();
      thread->set_specific();
      Writer     writer{sm, key};
      auto const heads = [&] {
        while (true) {
          STRIPE_TRY_LOCK(lock, &sm, thread.get());
          if (lock.is_locked()) {
            std::vector<Dir> found;
            Dir              entry;
            Dir const       *last = nullptr;
            while (sm.directory.probe(&key, &sm, &entry, &last)) {
              found.push_back(entry);
            }
            return found;
          }
          std::this_thread::yield();
        }
      };
      for (int64_t version = 0; !is_done; ++version) {
        // From here on it is told if the head is moved, so only now does it read that.
        writer.open();
        std::vector<Dir> const before = heads();
        FragmentRef const      old    = before.empty() ? FragmentRef{} : StripeEngine::ref_to(before.front());
        FragmentRef const      ref    = StripeEngine::ref_to(tagged(stripe.entry(place_of(version)), key));
        if (sm.fragments->publish(key, {
                                         {key, ref, old}
        }) != PublishStatus::DONE) {
          ++n_wrong;
        }
        n_left += sm.inbox.may_change(key);
        if (version % 2) {
          writer.close(); // A move that comes later has to be seen to without it.
        }
        Dir            found;
        Presence const presence = sm.find_entry(&key, &found);
        if (presence == Presence::ABSENT || (presence == Presence::FOUND && !is_version(found, version))) {
          ++n_wrong;
        }
        std::vector<Dir> const after = heads();
        if (after.size() != 1 || !is_version(after.front(), version)) {
          ++n_wrong;
        }
        ++n_checked;
        if (version % 2 == 0) {
          writer.close();
        }
      }
    });
  }
  threads.emplace_back([&] {
    auto thread = std::make_unique<EThread>();
    thread->set_specific();
    while (!is_done) {
      {
        SCOPED_MUTEX_LOCK(lock, sm.mutex, thread.get());
        for (int i = 0; i < WRITERS; ++i) {
          CacheKey const key = key_for(stripe, i % 2, TAG + i, i);
          Dir            entry;
          Dir const     *last = nullptr;
          if (sm.directory.probe(&key, &sm, &entry, &last) && dir_offset(&entry) % 2 == 1) {
            Dir const to = tagged(stripe.entry(dir_offset(&entry) + 1), key);
            sm.directory.overwrite(&key, &sm, &to, &entry);
            sm.stripe_engine.tell_moved(key, entry, to);
            ++n_moved;
          }
        }
        std::this_thread::sleep_for(std::chrono::microseconds(20));
      }
      std::this_thread::sleep_for(std::chrono::microseconds(20));
    }
  });
  std::this_thread::sleep_for(DURATION);
  is_done = true;
  for (std::thread &t : threads) {
    t.join();
  }

  CAPTURE(n_checked.load(), n_left.load(), n_moved.load());
  CHECK(n_wrong == 0);
  // It is only a test of this if that has happened.
  CHECK(n_left > 0);
  CHECK(n_moved > 0);
}

// Readers never hold the lock here, and the writer only changes the few buckets that they read.
TEST_CASE("What can be read is never absent while the directory changes")
{
  constexpr uint32_t BUCKETS   = 2;
  constexpr int      READERS   = 4;
  constexpr auto     DURATION  = std::chrono::seconds(3);
  constexpr uint32_t STABLE    = 0x100;
  constexpr uint32_t REWRITTEN = 0x200;
  constexpr uint32_t OTHER     = 0x300;
  constexpr uint32_t MISSING   = 0x400;

  TestStripe stripe;
  StripeSM  &sm  = stripe.sm;
  Directory &dir = sm.directory;

  std::atomic<bool>    is_done{false};
  std::atomic<int64_t> wrong{0}, hidden{0}, found_missing{0}, tries{0};

  {
    SCOPED_MUTEX_LOCK(lock, sm.mutex, this_ethread());
    Dir const entry{stripe.entry()};
    for (uint32_t b = 0; b < BUCKETS; ++b) {
      // Before the stable one in its chain, so that removing these moves it, or changes what leads to it.
      for (uint32_t tag : {OTHER, OTHER + 1, REWRITTEN, STABLE}) {
        CacheKey const key = key_for(stripe, b, tag, b);
        dir.insert(&key, &sm, &entry);
      }
    }
  }

  std::vector<std::thread> readers;
  for (int i = 0; i < READERS; ++i) {
    std::vector<CacheKey> stable, rewritten, missing;
    for (uint32_t b = 0; b < BUCKETS; ++b) {
      stable.push_back(key_for(stripe, b, STABLE, 100));
      rewritten.push_back(key_for(stripe, b, REWRITTEN, b));
      missing.push_back(key_for(stripe, b, MISSING, 101));
    }
    readers.emplace_back([&, stable, rewritten, missing] {
      int64_t my_wrong = 0, my_hidden = 0, my_missing = 0, my_tries = 0;
      while (!is_done.load(std::memory_order_relaxed)) {
        for (uint32_t b = 0; b < BUCKETS; ++b) {
          my_wrong   += is_absent(sm, stable[b]);
          my_hidden  += is_absent(sm, rewritten[b]);
          my_missing += is_absent(sm, missing[b]);
          ++my_tries;
        }
      }
      wrong         += my_wrong;
      hidden        += my_hidden;
      found_missing += my_missing;
      tries         += my_tries;
    });
  }

  std::vector<std::unique_ptr<Writer>> writers;
  for (uint32_t b = 0; b < BUCKETS; ++b) {
    writers.push_back(std::make_unique<Writer>(sm, key_for(stripe, b, REWRITTEN, b)));
  }

  Dir const  entry{stripe.entry()}, stale{stripe.stale_entry()};
  auto const end     = std::chrono::steady_clock::now() + DURATION;
  int64_t    changes = 0;
  for (; std::chrono::steady_clock::now() < end; ++changes) {
    uint32_t const b      = changes % BUCKETS;
    CacheKey const other  = key_for(stripe, b, OTHER + changes / BUCKETS % 2, b);
    CacheKey const key    = key_for(stripe, b, REWRITTEN, b);
    Writer        &writer = *writers[b];
    {
      SCOPED_MUTEX_LOCK(lock, sm.mutex, this_ethread());
      dir.remove(&other, &sm, &entry);
      writer.open();
    }
    // In between it is only known to be there by its writer, and then again by its entry.
    {
      SCOPED_MUTEX_LOCK(lock, sm.mutex, this_ethread());
      dir.remove(&key, &sm, &entry);
      dir.insert(&other, &sm, &stale);
      if (changes % 64 < BUCKETS) {
        dir.clean_segment(0, &sm);
      } else {
        dir.remove(&other, &sm, &stale);
      }
    }
    {
      SCOPED_MUTEX_LOCK(lock, sm.mutex, this_ethread());
      dir.insert(&key, &sm, &entry);
      writer.close();
      dir.insert(&other, &sm, &entry);
    }
  }
  is_done = true;
  for (auto &t : readers) {
    t.join();
  }

  CAPTURE(changes, tries.load(), found_missing.load());
  CHECK(wrong == 0);
  CHECK(hidden == 0);
  // It has to work while there are changes, not only be safe.
  CHECK(found_missing > 0);
}

TEST_CASE("An object is found if its entry is certainly valid")
{
  constexpr int64_t AGG_BLOCKS = AGG_SIZE / CACHE_BLOCK_SIZE;
  constexpr int64_t WRITTEN    = 1000; ///< The block that the write position is at.

  struct EntryCase {
    char const *description;
    int64_t     block;    ///< Where the document is.
    bool        is_older; ///< Whether it was written before the last time that the stripe was full.
    Presence    presence;
  };
  constexpr bool IS_OLDER = true, IS_NEWER = false;
  auto const     test  = GENERATE(values<EntryCase>({
    {"the first document",                     0,                        IS_NEWER, Presence::FOUND  },
    {"the last document written",              WRITTEN - 1,              IS_NEWER, Presence::FOUND  },
    {"newer than what was written",            WRITTEN,                  IS_NEWER, Presence::UNKNOWN},
    {"overwritten",                            WRITTEN - 1,              IS_OLDER, Presence::UNKNOWN},
    {"next to be overwritten",                 WRITTEN,                  IS_OLDER, Presence::UNKNOWN},
    {"the last that can be overwritten soon",  WRITTEN + AGG_BLOCKS - 1, IS_OLDER, Presence::UNKNOWN},
    {"the first that is not overwritten soon", WRITTEN + AGG_BLOCKS,     IS_OLDER, Presence::FOUND  },
  }));
  bool const     phase = GENERATE(false, true);
  CAPTURE(test.description, phase);

  TestStripe stripe;
  StripeSM  &sm = stripe.sm;
  SCOPED_MUTEX_LOCK(lock, sm.mutex, this_ethread());
  sm.directory.header->phase   = phase;
  sm.directory.header->agg_pos = sm.directory.header->write_pos = sm.start + WRITTEN * CACHE_BLOCK_SIZE;
  sm.publish_position();

  CacheKey const key   = key_for(stripe, 3, 0x123, 7);
  Dir            entry = stripe.entry(test.block + 1);
  dir_set_phase(&entry, test.is_older != phase);
  dir_set_approx_size(&entry, 100000);
  sm.directory.insert(&key, &sm, &entry);

  Dir found;
  REQUIRE(look_up(sm, key, &found) == test.presence);
  if (test.presence == Presence::FOUND) {
    CHECK(sm.dir_agg_valid(&found));
    CHECK(dir_offset(&found) == test.block + 1);
    CHECK(dir_phase(&found) == dir_phase(&entry));
    CHECK(dir_approx_size(&found) == dir_approx_size(&entry));

    Writer writer{sm, key};
    writer.open();
    CHECK(look_up(sm, key, &found) == Presence::UNKNOWN);
    writer.close();
    CHECK(look_up(sm, key, &found) == Presence::FOUND);
  }
}

// Each state of the directory has its own offset for the key, or has none after the stripe wraps around. What a reader finds
// has to be from a state that there was during the call.
TEST_CASE("What is found was there during the call")
{
  constexpr int  READERS  = 4;
  constexpr auto DURATION = std::chrono::seconds(3);
  constexpr int  WRAP     = 16; ///< The stripe wraps around once in this many states.

  TestStripe     stripe;
  StripeSM      &sm     = stripe.sm;
  Directory     &dir    = sm.directory;
  CacheKey const key    = key_for(stripe, 0, 0x100, 1);
  int64_t const  blocks = (sm.skip + sm.len - sm.start) / CACHE_BLOCK_SIZE - 1;
  REQUIRE(blocks > 1 << 16); // so that it takes more than one word of the entry
  auto offset_in = [=](int64_t state) -> int64_t { return state % WRAP == 0 ? 0 : 1 + state * 7919 % (blocks - 1); };

  std::atomic<bool>    is_done{false};
  std::atomic<int64_t> begun{0}, done{0}; ///< The latest state that there may be, and that there is.
  std::atomic<int64_t> wrong{0}, found{0}, absent{0}, wrong_absent{0};

  auto set_position = [&](off_t block) {
    dir.header->agg_pos = dir.header->write_pos = sm.start + block * CACHE_BLOCK_SIZE;
    sm.publish_position();
  };
  {
    SCOPED_MUTEX_LOCK(lock, sm.mutex, this_ethread());
    set_position(blocks);
  }

  std::vector<std::thread> readers;
  for (int i = 0; i < READERS; ++i) {
    readers.emplace_back([&] {
      int64_t my_wrong = 0, my_found = 0, my_absent = 0, my_wrong_absent = 0;
      while (!is_done.load(std::memory_order_relaxed)) {
        Dir            entry;
        int64_t const  first    = done.load(std::memory_order_acquire);
        Presence const presence = look_up(sm, key, &entry);
        // Not to be loaded before what look_up() reads.
        std::atomic_thread_fence(std::memory_order_acquire);
        int64_t const last = begun.load(std::memory_order_acquire);
        if (presence == Presence::UNKNOWN) {
          continue;
        }
        int64_t const offset   = presence == Presence::FOUND ? dir_offset(&entry) : 0;
        bool          is_right = false;
        for (int64_t state = first; state <= last && !is_right; ++state) {
          is_right = offset_in(state) == offset;
        }
        if (presence == Presence::FOUND) {
          ++my_found;
          my_wrong += !is_right;
        } else {
          ++my_absent;
          my_wrong_absent += !is_right;
        }
      }
      wrong        += my_wrong;
      found        += my_found;
      absent       += my_absent;
      wrong_absent += my_wrong_absent;
    });
  }

  Dir        current;
  int64_t    state = 0;
  auto const end   = std::chrono::steady_clock::now() + DURATION;
  while (std::chrono::steady_clock::now() < end) {
    ++state;
    {
      SCOPED_MUTEX_LOCK(lock, sm.mutex, this_ethread());
      begun.store(state, std::memory_order_seq_cst);
      if (int64_t const offset = offset_in(state); offset == 0) {
        dir.header->phase = !dir.header->phase;
        set_position(0);
        // As in agg_wrap(): what was written last time around goes, or it would look valid once the position is past it.
        dir.remove(&key, &sm, &current);
        dir.cleanup(&sm);
        set_position(blocks);
      } else {
        Dir const next = stripe.entry(offset);
        if (state % WRAP == 1) {
          dir.insert(&key, &sm, &next);
        } else {
          dir.overwrite(&key, &sm, &next, &current);
        }
        current = next;
      }
      done.store(state, std::memory_order_release);
    }
    for (int spin = state % 64; spin > 0; --spin) {
      std::atomic_signal_fence(std::memory_order_seq_cst);
    }
  }
  is_done = true;
  for (auto &t : readers) {
    t.join();
  }

  CAPTURE(state, found.load(), absent.load());
  CHECK(wrong == 0);
  CHECK(wrong_absent == 0);
  // It has to work while there are changes, not only be safe.
  CHECK(found > 0);
}
