/** @file

  Unit tests for CacheVC::openReadStartHead and the Read gauges Cache::open_read hands to it.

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

#include "main.h"

#include "../P_CacheDir.h"
#include "../P_CacheDoc.h"
#include "../P_CacheInternal.h"
#include "../RamCacheCLFUS.h"
#include "api/HttpAPIHooks.h"
#include "api/InkAPIInternal.h"
#include "tscore/InkErrno.h"

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstring>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <ostream>
#include <set>
#include <string>
#include <thread>
#include <vector>

// Required by main.h
int  cache_vols           = 1;
bool reuse_existing_cache = false;

namespace
{
constexpr int         READ            = static_cast<int>(CacheOpType::Read);
constexpr int         LOOKUP          = static_cast<int>(CacheOpType::Lookup);
constexpr std::size_t DOC_BUFFER_SIZE = 8192;
constexpr uint32_t    BODY_LEN        = 100;
constexpr char const *TEST_URL        = "http://www.example.com/open-read-start-head";
constexpr char const *FILLER_URL      = "http://www.example.com/open-read-start-head-filler";
// Past the aggregation buffer's high water mark, so writing this much sends what the buffer holds to disk.
constexpr std::size_t FILLER_SIZE = AGG_HIGH_WATER + 512 * 1024;

// Each wait polls every POLL_MS for at most MAX_WAIT, so a callback that never comes fails its case in ten seconds, which
// leaves an AddressSanitizer build room to spare. The limit is a clock time rather than a count of polls. The event queue
// runs any timer of 5 ms or less on the loop's next turn, so POLL_MS stays above that: a shorter one would spin, and the
// RAM hit case's probe would take the stripe lock on every turn while the flush it waits for is trying to get it.
constexpr int        POLL_MS  = 10;
constexpr ink_hrtime MAX_WAIT = HRTIME_SECONDS(10);

struct Gauges {
  int64_t cache = 0;
  int64_t vol   = 0;

  bool
  operator==(Gauges const &that) const
  {
    return cache == that.cache && vol == that.vol;
  }
};

std::ostream &
operator<<(std::ostream &os, Gauges const &g)
{
  return os << "{cache " << g.cache << ", vol " << g.vol << "}";
}

Gauges
read_gauges(StripeSM *stripe)
{
  return {ts::Metrics::Gauge::load(cache_rsb.status[READ].active),
          ts::Metrics::Gauge::load(stripe->cache_vol->vol_rsb.status[READ].active)};
}

Gauges
plus(Gauges g, int n)
{
  return {g.cache + n, g.vol + n};
}

int64_t
read_failures()
{
  return ts::Metrics::Counter::load(cache_rsb.status[READ].failure);
}

/** The stripe lock contention counters. */
Gauges
read_contention(StripeSM *stripe)
{
  return {ts::Metrics::Counter::load(cache_rsb.stripe_lock_contention),
          ts::Metrics::Counter::load(stripe->cache_vol->vol_rsb.stripe_lock_contention)};
}

/** Whether no thread holds the mutex and no hold is waiting to be adopted. */
bool
mutex_free(ProxyMutex *m)
{
  return m->thread_holding == nullptr && m->nthread_holding == 0 && !m->adopt_pending;
}

int64_t probe_offset(StripeSM *stripe, CacheKey const &key);

/** Records what a CacheVC calls back with. On a hit it closes the VC, as a client would. */
struct Reader : public Continuation {
  Reader(ProxyMutex *m, StripeSM *s, int error) : Continuation(m), stripe(s), close_error(error) { SET_HANDLER(&Reader::handle); }

  int
  handle(int ev, void *data)
  {
    if (ev == CACHE_EVENT_OPEN_READ_RWW) {
      return EVENT_DONE;
    }
    ++calls;
    event     = ev;
    result    = reinterpret_cast<intptr_t>(data);
    gauges    = read_gauges(stripe);
    held_here = stripe->mutex->thread_holding == this_ethread();
    adopt     = stripe->mutex->adopt_pending;
    if (watch) {
      watch_offset = probe_offset(stripe, *watch);
    }
    if (on_call) {
      on_call();
    }
    if (ev == CACHE_EVENT_OPEN_WRITE && keep_write) {
      *keep_write = static_cast<CacheVC *>(data);
      return EVENT_DONE;
    }
    if (ev == CACHE_EVENT_OPEN_READ) {
      CacheVC *vc  = static_cast<CacheVC *>(data);
      hit_evacuate = vc->f.hit_evacuate;
      from_memory  = vc->f.doc_from_ram_cache;
      vc->do_io_close(close_error);
    }
    if (ev == CACHE_EVENT_OPEN_WRITE) {
      static_cast<CacheVC *>(data)->do_io_close(EINVAL);
    }
    return EVENT_DONE;
  }

  StripeSM       *stripe;
  int             close_error;
  int             calls        = 0;
  int             event        = 0;
  intptr_t        result       = 0;
  int             hit_evacuate = -1;
  int             from_memory  = -1;
  bool            held_here    = false; ///< this thread held the stripe mutex during the callback
  bool            adopt        = false; ///< a handed off stripe hold was pending during the callback
  Gauges          gauges;
  CacheKey const *watch        = nullptr; ///< if set, the callback probes for this key
  int64_t         watch_offset = -1;      ///< what that probe found, as probe_offset reports it
  CacheVC       **keep_write   = nullptr; ///< if set, where to leave the VC of an open write, for the test to close
  /// If set, run after the event, result, gauges, lock state and probe are recorded, and before a hit's flags are read
  /// and its VC is closed. Not called for OPEN_READ_RWW.
  std::function<void()> on_call;
};

/** Holds a stripe mutex from another thread, under an EThread of its own, until release(). */
class StripeLockHolder
{
public:
  explicit StripeLockHolder(ProxyMutex *m) : _m(m)
  {
    _thread = std::thread([this] {
      EThread *self = new EThread();
      self->set_specific();
      bool locked = false;
      for (int i = 0; i < 1000 && !locked; ++i) {
        locked = MUTEX_TAKE_TRY_LOCK(_m, self);
        if (!locked) {
          std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
      }
      {
        std::unique_lock<std::mutex> lk(_lock);
        _held  = locked;
        _ready = true;
        _cv.notify_all();
        _cv.wait(lk, [this] { return _release; });
      }
      if (locked) {
        Mutex_unlock(_m, self);
      }
      delete self;
    });
    std::unique_lock<std::mutex> lk(_lock);
    _cv.wait(lk, [this] { return _ready; });
  }

  ~StripeLockHolder() { release(); }

  bool
  held() const
  {
    return _held;
  }

  void
  release()
  {
    if (_thread.joinable()) {
      {
        std::lock_guard<std::mutex> lk(_lock);
        _release = true;
      }
      _cv.notify_all();
      _thread.join();
    }
  }

private:
  ProxyMutex             *_m;
  std::thread             _thread;
  std::mutex              _lock;
  std::condition_variable _cv;
  bool                    _ready   = false;
  bool                    _held    = false;
  bool                    _release = false;
};

/** Writes one object through the cache, the way CacheTestHandler does. */
class WriteOnce : public CacheTestHandler
{
public:
  WriteOnce(std::size_t size, char const *url)
  {
    _wt        = new CacheWriteTest(size, this, url);
    _wt->mutex = this->mutex;
  }

  void
  start()
  {
    this_ethread()->schedule_imm(_wt);
  }

  void
  handle_cache_event(int event, CacheTestBase *base) override
  {
    switch (event) {
    case CACHE_EVENT_OPEN_WRITE:
      base->do_io_write();
      break;
    case VC_EVENT_WRITE_READY:
      base->reenable();
      break;
    case VC_EVENT_WRITE_COMPLETE:
      base->close();
      done = true;
      break;
    default:
      CHECK(false);
      base->close();
      done = failed = true;
      break;
    }
  }

  bool done   = false;
  bool failed = false;
};

Ptr<IOBufferData>
new_doc_buffer()
{
  Ptr<IOBufferData> data;
  data = new_IOBufferData(iobuffer_size_to_index(DOC_BUFFER_SIZE, MAX_BUFFER_SIZE_INDEX), MEMALIGNED);
  std::memset(data->data(), 0, DOC_BUFFER_SIZE);
  return data;
}

Doc *
init_doc(Ptr<IOBufferData> &data, CacheKey const &first_key, CacheKey const &key, uint32_t hlen)
{
  Doc *doc = reinterpret_cast<Doc *>(data->data());
  REQUIRE(sizeof(Doc) + hlen + BODY_LEN <= DOC_BUFFER_SIZE);
  doc->magic     = DOC_MAGIC;
  doc->len       = sizeof(Doc) + hlen + BODY_LEN;
  doc->hlen      = hlen;
  doc->total_len = BODY_LEN;
  doc->first_key = first_key;
  doc->key       = key;
  doc->doc_type  = CACHE_FRAG_TYPE_HTTP;
  doc->v_major   = CACHE_DB_MAJOR_VERSION;
  doc->v_minor   = CACHE_DB_MINOR_VERSION;
  doc->checksum  = DOC_NO_CHECKSUM;
  return doc;
}

/** A single fragment HTTP doc, unmarshalled as digest_fragment() leaves it. A negative content_length sends no header. edit, if
    set, changes the headers before they are marshalled. If is_as_on_disk then they are left marshalled. */
Ptr<IOBufferData>
make_http_doc(CacheKey const &first_key, int64_t content_length = -1, std::function<void(HTTPInfo &)> const &edit = {},
              bool is_as_on_disk = false)
{
  CacheKey object_key;
  rand_CacheKey(&object_key);

  HTTPInfo info;
  info.create();
  build_hdrs(info, TEST_URL);
  info.object_key_set(object_key);
  info.object_size_set(BODY_LEN);
  if (content_length >= 0) {
    info.response_get()->value_set_int64(static_cast<std::string_view>(MIME_FIELD_CONTENT_LENGTH), content_length);
  }
  if (edit) {
    edit(info);
  }

  int const         hlen = info.marshal_length();
  Ptr<IOBufferData> data = new_doc_buffer();
  Doc              *doc  = init_doc(data, first_key, object_key, hlen);
  REQUIRE(info.marshal(doc->hdr(), hlen) == hlen);
  info.destroy();
  if (!is_as_on_disk) {
    REQUIRE(CacheVC::unmarshal_alternates(doc, data));
  }
  return data;
}

/** An HTTP doc whose header block is all zeros and exactly one alternate long.

    CacheAlternateVector::attach() only walks a block longer than that, so it finds no alternate at all.
 */
Ptr<IOBufferData>
make_zero_vector_doc(CacheKey const &first_key)
{
  CacheKey object_key;
  rand_CacheKey(&object_key);
  Ptr<IOBufferData> data = new_doc_buffer();
  init_doc(data, first_key, object_key, sizeof(HTTPCacheAlt));
  return data;
}

/** An HTTP doc with two alternates that both match TEST_URL, whose bodies are in fragments the cache does not have. */
Ptr<IOBufferData>
make_missing_bodies_doc(CacheKey const &first_key)
{
  CacheAlternateVector alternates;
  for (int i = 0; i < 2; ++i) {
    CacheKey object_key;
    rand_CacheKey(&object_key);
    HTTPInfo info;
    info.create();
    build_hdrs(info, TEST_URL);
    info.object_key_set(object_key);
    info.object_size_set(BODY_LEN);
    CacheAlternate const alternate = http_alternate(info);
    alternates.insert(&alternate);
  }

  CacheKey doc_key;
  rand_CacheKey(&doc_key);
  int const         hlen = alternates.marshal_length();
  Ptr<IOBufferData> data = new_doc_buffer();
  Doc              *doc  = init_doc(data, first_key, doc_key, hlen);
  // The header block is written by itself, so the doc holds no body.
  doc->len       = sizeof(Doc) + hlen;
  doc->total_len = 0;
  REQUIRE(alternates.marshal(doc->hdr(), hlen) == hlen);
  REQUIRE(CacheVC::unmarshal_alternates(doc, data));
  return data;
}

/** An HTTP doc with a good alternate that matches TEST_URL, then a corrupt one. */
Ptr<IOBufferData>
make_corrupt_second_doc(CacheKey const &first_key)
{
  Ptr<IOBufferData> data = make_missing_bodies_doc(first_key);
  Doc              *doc  = reinterpret_cast<Doc *>(data->data());
  int const         len  = reinterpret_cast<HTTPCacheAlt *>(doc->hdr())->m_unmarshal_len;
  REQUIRE(static_cast<uint32_t>(len) < doc->hlen);
  reinterpret_cast<HTTPCacheAlt *>(doc->hdr() + len)->m_magic = CacheAltMagic::DEAD;
  return data;
}

/// What select_alt_hook() has seen.
struct {
  int calls      = 0;
  int calls_held = 0; ///< The calls made while the calling thread held a stripe lock.
} select_alt_seen;

int
select_alt_hook(TSCont /* contp ATS_UNUSED */, TSEvent /* event ATS_UNUSED */, void * /* edata ATS_UNUSED */)
{
  ++select_alt_seen.calls;
  if (std::any_of(gstripes, gstripes + gnstripes, [](StripeSM *s) { return s->mutex->thread_holding == this_ethread(); })) {
    ++select_alt_seen.calls_held;
  }
  return 0;
}

constexpr std::string_view VARIANT_FIELD = "X-Test-Variant";

/** Gives the cached response two Vary field lines, and the cached request a value for the field the second one names. A
    request without that field matches the first line, since neither request has Accept-Encoding, and misses the second. */
void
vary_on_two_lines(HTTPInfo &info)
{
  HTTPHdr *response = info.response_get();
  for (std::string_view name : {std::string_view{"Accept-Encoding"}, VARIANT_FIELD}) {
    MIMEField *field = response->field_create(static_cast<std::string_view>(MIME_FIELD_VARY));
    response->field_value_set(field, name);
    response->field_attach(field);
  }
  info.request_get()->value_set(VARIANT_FIELD, "cached");
}

struct Entry {
  Dir        dir;
  Dir const *last_collision = nullptr;
};

/** The first cache block past the aggregation window: where the hit evacuation window starts. */
off_t
evacuate_window_start(StripeSM *stripe)
{
  return (stripe->directory.header->write_pos + AGG_SIZE - stripe->start) / CACHE_BLOCK_SIZE;
}

/** Insert a head entry for key at cache block block, out of phase so that it reads as written last cycle, then probe for it
    the way Cache::open_read does. */
Entry
insert_entry(StripeSM *stripe, CacheKey const &key, off_t block)
{
  SCOPED_MUTEX_LOCK(lock, stripe->mutex, this_ethread());
  off_t const agg_valid_start = (stripe->directory.header->agg_pos - stripe->start + AGG_SIZE) / CACHE_BLOCK_SIZE;
  REQUIRE(block >= agg_valid_start);
  REQUIRE((block + 1) * CACHE_BLOCK_SIZE < stripe->len);

  Dir dir;
  dir_clear(&dir);
  dir_set_offset(&dir, block + 1);
  dir_set_phase(&dir, !stripe->directory.header->phase);
  dir_set_head(&dir, true);
  dir_set_approx_size(&dir, DOC_BUFFER_SIZE);
  REQUIRE(stripe->directory.insert(&key, stripe, &dir));

  Entry entry;
  dir_clear(&entry.dir);
  REQUIRE(stripe->directory.probe(&key, stripe, &entry.dir, &entry.last_collision));
  REQUIRE(dir_offset(&entry.dir) == block + 1);
  REQUIRE(stripe->dir_agg_valid(&entry.dir));
  return entry;
}

/** Insert an entry for key that is not valid, as if left from an earlier cycle. A read of it misses, but only finds that out
    with the stripe lock. */
void
insert_stale_entry(StripeSM *stripe, CacheKey const &key)
{
  SCOPED_MUTEX_LOCK(lock, stripe->mutex, this_ethread());
  Dir dir;
  dir_set_offset(&dir, stripe->len / CACHE_BLOCK_SIZE - 1);
  dir_set_phase(&dir, stripe->directory.header->phase);
  REQUIRE(!stripe->dir_valid(&dir));
  REQUIRE(stripe->directory.insert(&key, stripe, &dir));
}

/** The offset of the entry key probes to, or 0 if it finds none. */
int64_t
probe_offset(StripeSM *stripe, CacheKey const &key)
{
  SCOPED_MUTEX_LOCK(lock, stripe->mutex, this_ethread());
  Dir        dir;
  Dir const *last_collision = nullptr;
  dir_clear(&dir);
  if (!stripe->directory.probe(&key, stripe, &dir, &last_collision)) {
    return 0;
  }
  return dir_offset(&dir);
}

} // namespace

class OpenReadStartHeadTest : public CacheInit
{
public:
  OpenReadStartHeadTest()
  {
    _request.create();
    build_hdrs(_request, TEST_URL);
    _variant_request.create();
    build_hdrs(_variant_request, TEST_URL);
    _variant_request.request_get()->value_set(VARIANT_FIELD, "cached");
  }

  ~OpenReadStartHeadTest() override
  {
    _request.destroy();
    _variant_request.destroy();
  }

  int
  cache_init_success_callback(int /* event ATS_UNUSED */, void * /* e ATS_UNUSED */) override
  {
    REQUIRE(CacheProcessor::IsCacheEnabled() == CacheInitState::INITIALIZED);
    REQUIRE(gnstripes >= 1);
    _stripe = gstripes[0];
    add_cases();
    SET_HANDLER(&OpenReadStartHeadTest::run);
    return run(EVENT_IMMEDIATE, nullptr);
  }

private:
  // A step returns true once it is done; a step that returns false is polled again.
  using Step = std::function<bool()>;

#define EXPECT(cond)         \
  do {                       \
    if (!(cond)) {           \
      _failed.insert(_case); \
    }                        \
    INFO("case: " << _case); \
    CHECK(cond);             \
  } while (false)

  void
  begin(std::string name)
  {
    _steps.push_back([this, name] {
      _case = name;
      _cases.push_back(name);
      return true;
    });
  }

  void
  then(std::function<void()> f)
  {
    _steps.push_back([f] {
      f();
      return true;
    });
  }

  void
  wait_for(std::function<bool()> cond, std::string what)
  {
    _steps.push_back([this, cond, what] {
      if (_polls == 0) {
        _wait_start = ink_get_hrtime();
      }
      if (cond()) {
        return true;
      }
      if (ink_get_hrtime() - _wait_start >= MAX_WAIT) {
        _failed.insert(_case);
        INFO("case: " << _case);
        FAIL_CHECK("timed out waiting for " << what);
        return true;
      }
      return false;
    });
  }

  Reader *
  new_reader(StripeSM *stripe, int close_error = EINVAL)
  {
    _readers.push_back(std::make_unique<Reader>(this->mutex.get(), stripe, close_error));
    return _readers.back().get();
  }

  HttpReadPolicy *
  new_policy(HTTPHdr *request)
  {
    return &_policies.emplace_back(request, &_params);
  }

  /// A CacheVC in the state Cache::open_read leaves for a hit, with the Read gauges counted.
  CacheVC *
  new_read_vc(Reader *reader, CacheKey const &key, Entry const &entry, HTTPHdr *request = nullptr)
  {
    CacheVC *vc   = new_CacheVC(reader);
    vc->first_key = vc->key = vc->earliest_key = key;
    vc->stripe                                 = _stripe;
    vc->vio.op                                 = VIO::READ;
    vc->op_type                                = READ;
    vc->frag_type                              = CACHE_FRAG_TYPE_HTTP;
    vc->policy                                 = new_policy(request ? request : _request.request_get());
    vc->first_ref                              = StripeEngine::ref_to(entry.dir);
    ts::Metrics::Gauge::increment(cache_rsb.status[READ].active);
    ts::Metrics::Gauge::increment(_stripe->cache_vol->vol_rsb.status[READ].active);
    return vc;
  }

  /** Give a CacheVC what a search for a fragment comes to, after it has read @a data for @a entry. The search goes on from
      @a next. Returns what the CacheVC does, or EVENT_CONT if the search has to wait. */
  int
  deliver(CacheVC *vc, FragmentKind kind, Entry const &entry, Ptr<IOBufferData> const &data,
          StripeEngine::Search::Next next = StripeEngine::Search::Next::CHECK)
  {
    StripeEngine::Search search;
    search.dir               = entry.dir;
    search.last_collision    = entry.last_collision;
    search.buf               = data;
    search.nbytes            = DOC_BUFFER_SIZE;
    search.next              = next;
    vc->fragment_read.key    = vc->key;
    vc->fragment_read.kind   = kind;
    vc->fragment_read.reader = vc;
    if (!_stripe->stripe_engine.resume(vc->fragment_read, std::move(search))) {
      return EVENT_CONT;
    }
    return vc->handleEvent(FRAGMENT_EVENT_READ, nullptr);
  }

  /** Deliver the completed read of the first fragment to openReadStartHead and return what it returns. request, if set,
      replaces the test's own. */
  int
  start_head(Reader *reader, CacheKey const &key, Entry const &entry, Ptr<IOBufferData> const &data, HTTPHdr *request = nullptr)
  {
    CacheVC *vc = new_read_vc(reader, key, entry, request);
    SET_CONTINUATION_HANDLER(vc, &CacheVC::openReadStartHead);
    return deliver(vc, FragmentKind::HEAD, entry, data);
  }

  /** Blocks for entries, spaced so that no two cases share one, starting past the aggregation and evacuation windows. */
  off_t
  next_block()
  {
    SCOPED_MUTEX_LOCK(lock, _stripe->mutex, this_ethread());
    off_t const agg_valid_start = (_stripe->directory.header->agg_pos - _stripe->start + AGG_SIZE) / CACHE_BLOCK_SIZE;
    off_t const base            = std::max(agg_valid_start, evacuate_window_start(_stripe)) + 4096;
    return base + 64 * _next_entry++;
  }

  void add_cases();

  int
  run(int /* event ATS_UNUSED */, void * /* e ATS_UNUSED */)
  {
    while (_next < _steps.size()) {
      if (!_steps[_next]()) {
        ++_polls;
        this_ethread()->schedule_in(this, HRTIME_MSECONDS(POLL_MS));
        return EVENT_DONE;
      }
      ++_next;
      _polls = 0;
    }
    for (auto const &name : _cases) {
      std::printf("OpenReadStartHead case %s: %s\n", name.c_str(), _failed.count(name) ? "FAIL" : "PASS");
    }
    std::fflush(stdout);
    test_done();
    delete this;
    return EVENT_DONE;
  }

  StripeSM                            *_stripe = nullptr;
  HTTPInfo                             _request;
  HTTPInfo                             _variant_request; ///< _request with the field vary_on_two_lines adds
  MockHttpConfigAccessor               _params;
  std::deque<MockReadPolicy>           _policies; ///< One for each read, kept until every read is done.
  std::vector<Step>                    _steps;
  std::size_t                          _next       = 0;
  int                                  _polls      = 0;
  ink_hrtime                           _wait_start = 0; ///< when the step being polled first ran
  int                                  _next_entry = 0;
  std::string                          _case;
  std::vector<std::string>             _cases;
  std::set<std::string>                _failed;
  std::vector<std::unique_ptr<Reader>> _readers;
  std::unique_ptr<WriteOnce>           _writer;
  std::unique_ptr<WriteOnce>           _filler;
};

void
OpenReadStartHeadTest::add_cases()
{
  // 1. The entry's first fragment belongs to another object. The probe resumes past it, finds nothing, and the read misses.
  // The foreign doc is otherwise a valid hit, so a miss that fell through into alternate selection would serve it.
  {
    auto key     = std::make_shared<CacheKey>();
    auto reader  = std::make_shared<Reader *>();
    auto entry   = std::make_shared<Entry>();
    auto failure = std::make_shared<int64_t>();
    begin("1 collision miss");
    then([=, this] {
      rand_CacheKey(key.get());
      CacheKey foreign;
      rand_CacheKey(&foreign);
      *entry   = insert_entry(_stripe, *key, next_block());
      *reader  = new_reader(_stripe);
      *failure = read_failures();
      start_head(*reader, *key, *entry, make_http_doc(foreign));
    });
    wait_for([=] { return (*reader)->calls > 0; }, "the read to fail");
    then([=, this] {
      EXPECT((*reader)->calls == 1);
      EXPECT((*reader)->event == CACHE_EVENT_OPEN_READ_FAILED);
      EXPECT((*reader)->result == -ECACHE_NO_DOC);
      EXPECT(read_failures() == *failure + 1);
      // A collision is not corruption: the entry stays for the object it belongs to.
      EXPECT(probe_offset(_stripe, *key) == dir_offset(&entry->dir));
    });
  }

  // 1b. A lookup that finds its object counts as a success.
  {
    auto key     = std::make_shared<CacheKey>();
    auto reader  = std::make_shared<Reader *>();
    auto success = std::make_shared<int64_t>();
    auto failure = std::make_shared<int64_t>();
    begin("1b lookup hit");
    then([=, this] {
      rand_CacheKey(key.get());
      Entry entry  = insert_entry(_stripe, *key, next_block());
      *reader      = new_reader(_stripe);
      *success     = ts::Metrics::Counter::load(cache_rsb.status[LOOKUP].success);
      *failure     = ts::Metrics::Counter::load(cache_rsb.status[LOOKUP].failure);
      CacheVC *vc  = new_read_vc(*reader, *key, entry);
      vc->f.lookup = 1;
      SET_CONTINUATION_HANDLER(vc, &CacheVC::openReadStartHead);
      deliver(vc, FragmentKind::HEAD, entry, make_http_doc(*key));
    });
    wait_for([=] { return (*reader)->calls > 0; }, "the lookup to finish");
    then([=, this] {
      EXPECT((*reader)->calls == 1);
      EXPECT((*reader)->event == CACHE_EVENT_LOOKUP);
      EXPECT(ts::Metrics::Counter::load(cache_rsb.status[LOOKUP].success) == *success + 1);
      EXPECT(ts::Metrics::Counter::load(cache_rsb.status[LOOKUP].failure) == *failure);
    });
  }

  // 2. The header block holds no alternate, or a corrupt one after a good one. The read fails and the entry goes, so a fresh copy
  // can be stored and found. The stripe is free, so the entry is gone before the client is called back, and the client's own write
  // of a fresh copy cannot find it. Case 3d covers a busy stripe, where the client is called back first.
  for (auto make_doc : {make_zero_vector_doc, make_corrupt_second_doc}) {
    auto key     = std::make_shared<CacheKey>();
    auto reader  = std::make_shared<Reader *>();
    auto entry   = std::make_shared<Entry>();
    auto failure = std::make_shared<int64_t>();
    auto gauges  = std::make_shared<Gauges>();
    auto ret     = std::make_shared<int>(EVENT_CONT);
    begin(make_doc == make_zero_vector_doc ? "2 no alternate, lock free" : "2 corrupt alternate, lock free");
    then([=, this] {
      rand_CacheKey(key.get());
      *entry           = insert_entry(_stripe, *key, next_block());
      *reader          = new_reader(_stripe);
      (*reader)->watch = key.get();
      *failure         = read_failures();
      *gauges          = read_gauges(_stripe);
      *ret             = start_head(*reader, *key, *entry, make_doc(*key));
      // start_head returned EVENT_DONE and the gauges show the VC already freed, as 3c also checks.
      EXPECT(*ret == EVENT_DONE);
      EXPECT(read_gauges(_stripe) == *gauges);
    });
    wait_for([=] { return (*reader)->calls > 0; }, "the read to fail");
    then([=, this] {
      EXPECT((*reader)->calls == 1);
      EXPECT((*reader)->event == CACHE_EVENT_OPEN_READ_FAILED);
      EXPECT((*reader)->result == -ECACHE_BAD_META_DATA);
      EXPECT((*reader)->watch_offset == 0);
      EXPECT(read_failures() == *failure + 1);
      EXPECT(probe_offset(_stripe, *key) == 0);
    });
  }

  // 3. The stripe is busy when the bad entry is to be removed. fail_and_remove_head has failed the read and left the
  // removal to the engine, and cases 3a and 3b start at that. It retries until the lock is free. With moved set the entry is moved,
  // as evacuation would, while the removal waits, and the moved entry must survive.
  for (bool moved : {false, true}) {
    auto key        = std::make_shared<CacheKey>();
    auto reader     = std::make_shared<Reader *>();
    auto entry      = std::make_shared<Entry>();
    auto holder     = std::make_shared<std::unique_ptr<StripeLockHolder>>();
    auto failure    = std::make_shared<int64_t>();
    auto gauges     = std::make_shared<Gauges>();
    auto new_offset = std::make_shared<int64_t>(0);
    auto retried_at = std::make_shared<ink_hrtime>(0);
    begin(moved ? "3b bad vector, lock busy, entry moved" : "3a bad vector, lock busy");
    then([=, this] {
      rand_CacheKey(key.get());
      *entry   = insert_entry(_stripe, *key, next_block());
      *reader  = new_reader(_stripe);
      *failure = read_failures();
      *gauges  = read_gauges(_stripe);
      *holder  = std::make_unique<StripeLockHolder>(_stripe->mutex.get());
      REQUIRE((*holder)->held());

      int64_t const contention = ts::Metrics::Counter::load(cache_rsb.stripe_lock_contention);
      _stripe->fragments->remove(*key, StripeEngine::ref_to(entry->dir));

      // The try-lock failed, so it is to be retried.
      EXPECT(ts::Metrics::Counter::load(cache_rsb.stripe_lock_contention) == contention + 1);
      *retried_at = ink_get_hrtime() + HRTIME_MSECONDS(10 * cache_config_mutex_retry_delay);

      // The retry cannot run until this returns to the event loop, so the entry can be checked, or moved, first.
      (*holder)->release();
      EXPECT(probe_offset(_stripe, *key) == dir_offset(&entry->dir));
      if (moved) {
        SCOPED_MUTEX_LOCK(lock, _stripe->mutex, this_ethread());
        Dir to = entry->dir;
        dir_set_offset(&to, dir_offset(&entry->dir) + 8);
        Dir        from        = entry->dir;
        bool const overwritten = _stripe->directory.overwrite(key.get(), _stripe, &to, &from, true);
        EXPECT(overwritten);
        *new_offset = dir_offset(&to);
      }
    });
    // Nothing tells of a removal that finds the entry moved, so give that time.
    wait_for([=, this] { return moved ? ink_get_hrtime() > *retried_at : probe_offset(_stripe, *key) == 0; },
             "the retried removal");
    then([=, this] {
      EXPECT((*reader)->calls == 0);
      EXPECT(read_failures() == *failure);
      EXPECT(probe_offset(_stripe, *key) == *new_offset);
      holder->reset();
    });
  }

  // 3c. Another thread takes the stripe while the client is called back. The stripe was free at the removal, so the
  // entry is already gone and nothing waits on the lock: openReadStartHead returns EVENT_DONE, with the VC freed.
  // Cache::open_read runs it synchronously on a RAM cache hit, and any other return would make Cache::open_read return
  // &c->_action for a read that has already called the client back. Case 3d covers a stripe already busy when the removal is tried.
  {
    auto key     = std::make_shared<CacheKey>();
    auto reader  = std::make_shared<Reader *>();
    auto entry   = std::make_shared<Entry>();
    auto holder  = std::make_shared<std::unique_ptr<StripeLockHolder>>();
    auto failure = std::make_shared<int64_t>();
    auto gauges  = std::make_shared<Gauges>();
    begin("3c bad vector, stripe taken during the callback");
    then([=, this] {
      rand_CacheKey(key.get());
      *entry                   = insert_entry(_stripe, *key, next_block());
      *reader                  = new_reader(_stripe);
      (*reader)->watch         = key.get();
      *failure                 = read_failures();
      *gauges                  = read_gauges(_stripe);
      (*reader)->on_call       = [=, this] { *holder = std::make_unique<StripeLockHolder>(_stripe->mutex.get()); };
      int64_t const contention = ts::Metrics::Counter::load(cache_rsb.stripe_lock_contention);
      int const     ret        = start_head(*reader, *key, *entry, make_zero_vector_doc(*key));
      REQUIRE(*holder != nullptr);
      REQUIRE((*holder)->held());

      EXPECT((*reader)->calls == 1);
      EXPECT((*reader)->event == CACHE_EVENT_OPEN_READ_FAILED);
      EXPECT((*reader)->result == -ECACHE_BAD_META_DATA);
      EXPECT((*reader)->watch_offset == 0);
      EXPECT(read_failures() == *failure + 1);
      EXPECT(ret == EVENT_DONE);
      EXPECT(ts::Metrics::Counter::load(cache_rsb.stripe_lock_contention) == contention);
      EXPECT(read_gauges(_stripe) == *gauges);
      (*holder)->release();
      EXPECT(probe_offset(_stripe, *key) == 0);
      holder->reset();
    });
  }

  // 3d. Unlike 3c, the stripe is already busy when fail_and_remove_head tries it. A test has no hook between
  // openReadStartHead's unlock and that try-lock, so it calls fail_and_remove_head directly. The read fails at once rather than
  // wait for the lock, returns EVENT_DONE for the reason 3c gives, and leaves the removal to the engine's retry.
  {
    auto key     = std::make_shared<CacheKey>();
    auto reader  = std::make_shared<Reader *>();
    auto entry   = std::make_shared<Entry>();
    auto holder  = std::make_shared<std::unique_ptr<StripeLockHolder>>();
    auto failure = std::make_shared<int64_t>();
    auto gauges  = std::make_shared<Gauges>();
    begin("3d bad vector, removal finds the lock busy");
    then([=, this] {
      rand_CacheKey(key.get());
      *entry   = insert_entry(_stripe, *key, next_block());
      *reader  = new_reader(_stripe);
      *failure = read_failures();
      *gauges  = read_gauges(_stripe);
      *holder  = std::make_unique<StripeLockHolder>(_stripe->mutex.get());
      REQUIRE((*holder)->held());

      CacheVC      *vc         = new_read_vc(*reader, *key, *entry);
      int64_t const contention = ts::Metrics::Counter::load(cache_rsb.stripe_lock_contention);
      int const     ret        = vc->fail_and_remove_head(ECACHE_BAD_META_DATA);

      EXPECT((*reader)->calls == 1);
      EXPECT((*reader)->event == CACHE_EVENT_OPEN_READ_FAILED);
      EXPECT((*reader)->result == -ECACHE_BAD_META_DATA);
      EXPECT(read_failures() == *failure + 1);
      EXPECT(ret == EVENT_DONE);
      EXPECT(ts::Metrics::Counter::load(cache_rsb.stripe_lock_contention) == contention + 1);
      (*holder)->release();
      EXPECT(probe_offset(_stripe, *key) == dir_offset(&entry->dir));
    });
    wait_for([=, this] { return probe_offset(_stripe, *key) == 0; }, "the retried removal");
    then([=, this] {
      EXPECT((*reader)->calls == 1);
      EXPECT(read_gauges(_stripe) == *gauges);
      EXPECT(probe_offset(_stripe, *key) == 0);
      holder->reset();
    });
  }

  // 4. A hit inside the hit evacuation window is marked for evacuation, unless it is over the size limit.
  struct EvacCase {
    char const *name;
    bool        in_window;
    int         size_limit;
    int         expect;
  };
  for (EvacCase c : {
         EvacCase{"4a hit evacuate, in window",       true,  0,            1},
         EvacCase{"4b hit evacuate, outside window",  false, 0,            0},
         EvacCase{"4c hit evacuate, over size limit", true,  BODY_LEN - 1, 0},
         EvacCase{"4d hit evacuate, at size limit",   true,  BODY_LEN,     1},
  }) {
    auto key    = std::make_shared<CacheKey>();
    auto reader = std::make_shared<Reader *>();
    auto saved  = std::make_shared<std::pair<off_t, int>>();
    begin(c.name);
    then([=, this] {
      constexpr off_t WINDOW = 64;
      rand_CacheKey(key.get());
      *saved                               = {_stripe->hit_evacuate_window, cache_config_hit_evacuate_size_limit};
      _stripe->hit_evacuate_window         = WINDOW;
      cache_config_hit_evacuate_size_limit = c.size_limit;

      off_t block;
      {
        SCOPED_MUTEX_LOCK(lock, _stripe->mutex, this_ethread());
        off_t const agg_valid_start = (_stripe->directory.header->agg_pos - _stripe->start + AGG_SIZE) / CACHE_BLOCK_SIZE;
        off_t const window_start    = evacuate_window_start(_stripe);
        REQUIRE(agg_valid_start < window_start + WINDOW);
        block = c.in_window ? std::max(agg_valid_start, window_start) : std::max(agg_valid_start, window_start + 2 * WINDOW);
      }
      Entry entry = insert_entry(_stripe, *key, block);
      {
        SCOPED_MUTEX_LOCK(lock, _stripe->mutex, this_ethread());
        REQUIRE(static_cast<bool>(_stripe->within_hit_evacuate_window(&entry.dir)) == c.in_window);
      }
      *reader = new_reader(_stripe);
      start_head(*reader, *key, entry, make_http_doc(*key));
    });
    wait_for([=] { return (*reader)->calls > 0; }, "the read to open");
    then([=, this] {
      _stripe->hit_evacuate_window         = saved->first;
      cache_config_hit_evacuate_size_limit = saved->second;
      EXPECT((*reader)->calls == 1);
      EXPECT((*reader)->event == CACHE_EVENT_OPEN_READ);
      EXPECT((*reader)->hit_evacuate == c.expect);
    });
  }

  // 5. The alternate's Content-Length disagrees with its object size. The read fails as bad metadata and is counted invalid.
  {
    auto key     = std::make_shared<CacheKey>();
    auto reader  = std::make_shared<Reader *>();
    auto entry   = std::make_shared<Entry>();
    auto invalid = std::make_shared<std::pair<int64_t, int64_t>>();
    begin("5 content length mismatch");
    then([=, this] {
      rand_CacheKey(key.get());
      *entry   = insert_entry(_stripe, *key, next_block());
      *reader  = new_reader(_stripe);
      *invalid = {ts::Metrics::Counter::load(cache_rsb.read_invalid),
                  ts::Metrics::Counter::load(_stripe->cache_vol->vol_rsb.read_invalid)};
      start_head(*reader, *key, *entry, make_http_doc(*key, BODY_LEN - 1));
    });
    wait_for([=] { return (*reader)->calls > 0; }, "the read to fail");
    then([=, this] {
      EXPECT((*reader)->calls == 1);
      EXPECT((*reader)->event == CACHE_EVENT_OPEN_READ_FAILED);
      EXPECT((*reader)->result == -ECACHE_BAD_META_DATA);
      EXPECT(ts::Metrics::Counter::load(cache_rsb.read_invalid) == invalid->first + 1);
      EXPECT(ts::Metrics::Counter::load(_stripe->cache_vol->vol_rsb.read_invalid) == invalid->second + 1);
      // A Content-Length mismatch fails the read but keeps the entry.
      EXPECT(probe_offset(_stripe, *key) == dir_offset(&entry->dir));
    });
  }

  // 6. The Read active gauges, through Cache::open_read. Each part reads its own baseline.
  {
    // 6a. A miss holds no VC, so the gauges are back at the baseline by the time the caller hears of it.
    auto reader   = std::make_shared<Reader *>();
    auto baseline = std::make_shared<Gauges>();
    auto attempts = std::make_shared<std::vector<Reader *>>();
    begin("6a gauges, miss");
    wait_for(
      [=, this] {
        // Start no attempt while an earlier one is still retrying on a busy stripe, so the baseline is read with no VC
        // in flight.
        if (std::any_of(attempts->begin(), attempts->end(), [](Reader *r) { return r->calls == 0; })) {
          return false;
        }
        HttpCacheKey key;
        rand_CacheKey(&key.hash);
        StripeSM *stripe = caches[CACHE_FRAG_TYPE_HTTP]->key_to_stripe(&key.hash, key.hostname);
        insert_stale_entry(stripe, key.hash);
        *baseline = read_gauges(stripe);
        *reader   = new_reader(stripe);
        attempts->push_back(*reader);
        cacheProcessor.open_read(*reader, &key, new_policy(_request.request_get()));
        // A busy stripe sends open_read down its retry path, which is part 6b; try again for the try-lock miss.
        return (*reader)->calls == 1 || attempts->size() == 50;
      },
      "a miss that took the stripe lock");
    // If the last attempt found the stripe busy it is still retrying; let it finish so it cannot move a later part's
    // baseline.
    wait_for([=] { return std::all_of(attempts->begin(), attempts->end(), [](Reader *r) { return r->calls > 0; }); },
             "every attempt's read to finish");
    then([=, this] {
      EXPECT((*reader)->calls == 1);
      EXPECT((*reader)->event == CACHE_EVENT_OPEN_READ_FAILED);
      EXPECT((*reader)->result == -ECACHE_NO_DOC);
      EXPECT((*reader)->gauges == *baseline);
      EXPECT(read_gauges((*reader)->stripe) == *baseline);
    });
  }
  {
    // 6b. The stripe is busy, so open_read hands the count to a VC that retries. It comes back once that VC is freed.
    auto reader   = std::make_shared<Reader *>();
    auto baseline = std::make_shared<Gauges>();
    auto holder   = std::make_shared<std::unique_ptr<StripeLockHolder>>();
    begin("6b gauges, busy lock retry");
    then([=, this] {
      HttpCacheKey key;
      rand_CacheKey(&key.hash);
      StripeSM *stripe = caches[CACHE_FRAG_TYPE_HTTP]->key_to_stripe(&key.hash, key.hostname);
      insert_stale_entry(stripe, key.hash);
      *holder = std::make_unique<StripeLockHolder>(stripe->mutex.get());
      REQUIRE((*holder)->held());
      *baseline               = read_gauges(stripe);
      *reader                 = new_reader(stripe);
      Gauges const contention = read_contention(stripe);
      Action      *action     = cacheProcessor.open_read(*reader, &key, new_policy(_request.request_get()));
      EXPECT(action != ACTION_RESULT_DONE);
      EXPECT((*reader)->calls == 0);
      EXPECT(read_gauges(stripe) == plus(*baseline, 1));
      EXPECT(read_contention(stripe) == plus(contention, 1));
      (*holder)->release();
    });
    wait_for([=] { return (*reader)->calls > 0; }, "the retried read to miss");
    wait_for([=] { return read_gauges((*reader)->stripe) == *baseline; }, "the gauges to return to the baseline");
    then([=, this] {
      EXPECT((*reader)->calls == 1);
      EXPECT((*reader)->event == CACHE_EVENT_OPEN_READ_FAILED);
      EXPECT((*reader)->result == -ECACHE_NO_DOC);
      EXPECT(read_gauges((*reader)->stripe) == *baseline);
      holder->reset();
    });
  }
  {
    // 6c. A hit holds one count while the VC is open, and close gives it back.
    auto reader   = std::make_shared<Reader *>();
    auto baseline = std::make_shared<Gauges>();
    auto key      = std::make_shared<HttpCacheKey>();
    begin("6c gauges, hit then close");
    then([=, this] {
      // The object lives at the request's own URL, so the read selects its alternate as a client's would.
      *key    = generate_key(_request);
      _writer = std::make_unique<WriteOnce>(1024, TEST_URL);
      _writer->start();
    });
    wait_for([=, this] { return _writer->done; }, "the object to be written");
    // Wait for the writer to close and leave the open directory, so the read is a plain hit rather than a read while writing.
    wait_for(
      [=] {
        StripeSM *stripe = caches[CACHE_FRAG_TYPE_HTTP]->key_to_stripe(&key->hash, key->hostname);
        SCOPED_MUTEX_LOCK(lock, stripe->mutex, this_ethread());
        return stripe->open_read(&key->hash) == nullptr;
      },
      "the writer to leave the open directory");
    then([=, this] {
      EXPECT(!_writer->failed);
      StripeSM *stripe = caches[CACHE_FRAG_TYPE_HTTP]->key_to_stripe(&key->hash, key->hostname);
      *baseline        = read_gauges(stripe);
      *reader          = new_reader(stripe, -1);
      cacheProcessor.open_read(*reader, key.get(), new_policy(_request.request_get()));
    });
    wait_for([=] { return (*reader)->calls > 0; }, "the read to open");
    wait_for([=] { return read_gauges((*reader)->stripe) == *baseline; }, "the gauges to return to the baseline");
    then([=, this] {
      EXPECT((*reader)->calls == 1);
      EXPECT((*reader)->event == CACHE_EVENT_OPEN_READ);
      EXPECT((*reader)->gauges == plus(*baseline, 1));
      EXPECT(read_gauges((*reader)->stripe) == *baseline);
    });
  }

  {
    // 6d. As 6a, through the open_read for documents that are not HTTP, which counts its gauges the same way.
    auto reader   = std::make_shared<Reader *>();
    auto baseline = std::make_shared<Gauges>();
    auto attempts = std::make_shared<std::vector<Reader *>>();
    begin("6d gauges, miss, not HTTP");
    wait_for(
      [=, this] {
        // Start no attempt while an earlier one is still retrying on a busy stripe, so the baseline is read with no VC
        // in flight.
        if (std::any_of(attempts->begin(), attempts->end(), [](Reader *r) { return r->calls == 0; })) {
          return false;
        }
        CacheKey key;
        rand_CacheKey(&key);
        StripeSM *stripe = caches[CACHE_FRAG_TYPE_NONE]->key_to_stripe(&key, std::string_view{});
        insert_stale_entry(stripe, key);
        *baseline = read_gauges(stripe);
        *reader   = new_reader(stripe);
        attempts->push_back(*reader);
        cacheProcessor.open_read(*reader, &key, CACHE_FRAG_TYPE_NONE);
        return (*reader)->calls == 1 || attempts->size() == 50;
      },
      "a miss that took the stripe lock");
    wait_for([=] { return std::all_of(attempts->begin(), attempts->end(), [](Reader *r) { return r->calls > 0; }); },
             "every attempt's read to finish");
    then([=, this] {
      EXPECT((*reader)->calls == 1);
      EXPECT((*reader)->event == CACHE_EVENT_OPEN_READ_FAILED);
      EXPECT((*reader)->result == -ECACHE_NO_DOC);
      EXPECT((*reader)->gauges == *baseline);
      EXPECT(read_gauges((*reader)->stripe) == *baseline);
    });
  }
  {
    // 6e. As 6b, through the open_read for documents that are not HTTP.
    auto reader   = std::make_shared<Reader *>();
    auto baseline = std::make_shared<Gauges>();
    auto holder   = std::make_shared<std::unique_ptr<StripeLockHolder>>();
    begin("6e gauges, busy lock retry, not HTTP");
    then([=, this] {
      CacheKey key;
      rand_CacheKey(&key);
      StripeSM *stripe = caches[CACHE_FRAG_TYPE_NONE]->key_to_stripe(&key, std::string_view{});
      insert_stale_entry(stripe, key);
      *holder = std::make_unique<StripeLockHolder>(stripe->mutex.get());
      REQUIRE((*holder)->held());
      *baseline               = read_gauges(stripe);
      *reader                 = new_reader(stripe);
      Gauges const contention = read_contention(stripe);
      Action      *action     = cacheProcessor.open_read(*reader, &key, CACHE_FRAG_TYPE_NONE);
      EXPECT(action != ACTION_RESULT_DONE);
      EXPECT((*reader)->calls == 0);
      EXPECT(read_gauges(stripe) == plus(*baseline, 1));
      EXPECT(read_contention(stripe) == plus(contention, 1));
      (*holder)->release();
    });
    wait_for([=] { return (*reader)->calls > 0; }, "the retried read to miss");
    wait_for([=] { return read_gauges((*reader)->stripe) == *baseline; }, "the gauges to return to the baseline");
    then([=, this] {
      EXPECT((*reader)->calls == 1);
      EXPECT((*reader)->event == CACHE_EVENT_OPEN_READ_FAILED);
      EXPECT((*reader)->result == -ECACHE_NO_DOC);
      EXPECT(read_gauges((*reader)->stripe) == *baseline);
      holder->reset();
    });
  }
  {
    // 6f. A hit through the open_read for documents that are not HTTP: the VC it creates holds the count until it is
    // closed. It reads 6c's object, whose first fragment holds the whole document, so it fails too if 6c did.
    auto reader   = std::make_shared<Reader *>();
    auto baseline = std::make_shared<Gauges>();
    auto key      = std::make_shared<HttpCacheKey>();
    begin("6f gauges, hit then close, not HTTP");
    then([=, this] {
      *key             = generate_key(_request);
      StripeSM *stripe = caches[CACHE_FRAG_TYPE_NONE]->key_to_stripe(&key->hash, std::string_view{});
      *baseline        = read_gauges(stripe);
      *reader          = new_reader(stripe, -1);
      cacheProcessor.open_read(*reader, &key->hash, CACHE_FRAG_TYPE_NONE);
    });
    wait_for([=] { return (*reader)->calls > 0; }, "the read to open");
    wait_for([=] { return read_gauges((*reader)->stripe) == *baseline; }, "the gauges to return to the baseline");
    then([=, this] {
      EXPECT((*reader)->calls == 1);
      EXPECT((*reader)->event == CACHE_EVENT_OPEN_READ);
      EXPECT((*reader)->gauges == plus(*baseline, 1));
      EXPECT(read_gauges((*reader)->stripe) == *baseline);
    });
  }

  // 6g. The stripe is busy when a write opens, through each open_write. The first miss of the lock counts as contention.
  for (bool http : {true, false}) {
    auto reader = std::make_shared<Reader *>();
    auto holder = std::make_shared<std::unique_ptr<StripeLockHolder>>();
    begin(http ? "6g write, busy lock retry" : "6h write, busy lock retry, not HTTP");
    then([=, this] {
      HttpCacheKey key;
      rand_CacheKey(&key.hash);
      CacheFragType const type   = http ? CACHE_FRAG_TYPE_HTTP : CACHE_FRAG_TYPE_NONE;
      StripeSM           *stripe = caches[type]->key_to_stripe(&key.hash, std::string_view{});
      *holder                    = std::make_unique<StripeLockHolder>(stripe->mutex.get());
      REQUIRE((*holder)->held());
      *reader                 = new_reader(stripe);
      Gauges const contention = read_contention(stripe);
      Action      *action     = http ? cacheProcessor.open_write(*reader, &key, CacheAlternateWrite::add()) :
                                       cacheProcessor.open_write(*reader, &key.hash, CACHE_FRAG_TYPE_NONE);
      EXPECT(action != ACTION_RESULT_DONE);
      EXPECT((*reader)->calls == 0);
      EXPECT(read_contention(stripe) == plus(contention, 1));
      (*holder)->release();
    });
    wait_for([=] { return (*reader)->calls > 0; }, "the retried write to open");
    then([=, this] {
      EXPECT((*reader)->event == CACHE_EVENT_OPEN_WRITE);
      holder->reset();
    });
  }

  // 7. The cached response varies on two Vary field lines. A request that matches only the first misses: the read fails
  // as an alternate miss, which says nothing about the document, so the entry stays. A request that matches both hits.
  for (bool matches : {false, true}) {
    auto key     = std::make_shared<CacheKey>();
    auto reader  = std::make_shared<Reader *>();
    auto entry   = std::make_shared<Entry>();
    auto failure = std::make_shared<int64_t>();
    auto saved   = std::make_shared<int>();
    begin(matches ? "7b two Vary lines, both match" : "7a two Vary lines, second misses");
    then([=, this] {
      rand_CacheKey(key.get());
      *saved                        = cache_config_select_alternate;
      cache_config_select_alternate = 1;
      *entry                        = insert_entry(_stripe, *key, next_block());
      *reader                       = new_reader(_stripe);
      *failure                      = read_failures();
      start_head(*reader, *key, *entry, make_http_doc(*key, -1, vary_on_two_lines),
                 matches ? _variant_request.request_get() : nullptr);
    });
    wait_for([=] { return (*reader)->calls > 0; }, matches ? "the read to open" : "the read to fail");
    then([=, this] {
      cache_config_select_alternate = *saved;
      EXPECT((*reader)->calls == 1);
      if (matches) {
        EXPECT((*reader)->event == CACHE_EVENT_OPEN_READ);
        EXPECT(read_failures() == *failure);
      } else {
        EXPECT((*reader)->event == CACHE_EVENT_OPEN_READ_FAILED);
        EXPECT((*reader)->result == -ECACHE_ALT_MISS);
        EXPECT(read_failures() == *failure + 1);
      }
      EXPECT(probe_offset(_stripe, *key) == dir_offset(&entry->dir));
    });
  }

  // 8. The alternate's Content-Length equals its object size, so the read opens and nothing is counted invalid.
  {
    auto key     = std::make_shared<CacheKey>();
    auto reader  = std::make_shared<Reader *>();
    auto invalid = std::make_shared<int64_t>();
    begin("8 content length matches");
    then([=, this] {
      rand_CacheKey(key.get());
      Entry entry = insert_entry(_stripe, *key, next_block());
      *reader     = new_reader(_stripe);
      *invalid    = ts::Metrics::Counter::load(cache_rsb.read_invalid);
      start_head(*reader, *key, entry, make_http_doc(*key, BODY_LEN));
    });
    wait_for([=] { return (*reader)->calls > 0; }, "the read to open");
    then([=, this] {
      EXPECT((*reader)->calls == 1);
      EXPECT((*reader)->event == CACHE_EVENT_OPEN_READ);
      EXPECT(ts::Metrics::Counter::load(cache_rsb.read_invalid) == *invalid);
    });
  }

  // 9. A hit on the RAM cache, through Cache::open_read. open_read hands its stripe hold to openReadStartHead, which adopts
  // it and lets it go before the callback; once the read is done no hold may be left, nor a hand-off left pending. The
  // object 6c wrote is still in the aggregation buffer, so a filler write first sends it to disk. That write is
  // asynchronous and a read served from the buffer finishes at once, so the case waits until the object's entry has left
  // the buffer. It then reads the object until a read is served from the RAM cache, since the first comes from disk.
  {
    auto reader  = std::make_shared<Reader *>(nullptr);
    auto key     = std::make_shared<HttpCacheKey>();
    auto hits    = std::make_shared<int64_t>(0);
    auto ram_hit = std::make_shared<bool>(false);
    begin("9 RAM hit hand-off");
    then([=, this] {
      *key    = generate_key(_request);
      _filler = std::make_unique<WriteOnce>(FILLER_SIZE, FILLER_URL);
      _filler->start();
    });
    wait_for([=, this] { return _filler->done; }, "the filler to be written");
    then([=, this] {
      EXPECT(!_filler->failed);
      HTTPInfo filler;
      filler.create();
      build_hdrs(filler, FILLER_URL);
      HttpCacheKey const filler_key = generate_key(filler);
      filler.destroy();
      // The filler only flushes the buffer the object is in if both map to the same stripe.
      EXPECT(caches[CACHE_FRAG_TYPE_HTTP]->key_to_stripe(&filler_key.hash, filler_key.hostname) ==
             caches[CACHE_FRAG_TYPE_HTTP]->key_to_stripe(&key->hash, key->hostname));
    });
    // The buffer's write to disk is done once the stripe's write position has moved past the object's entry.
    wait_for(
      [=] {
        StripeSM *stripe = caches[CACHE_FRAG_TYPE_HTTP]->key_to_stripe(&key->hash, key->hostname);
        SCOPED_MUTEX_LOCK(lock, stripe->mutex, this_ethread());
        Dir        dir;
        Dir const *last_collision = nullptr;
        dir_clear(&dir);
        return stripe->directory.probe(&key->hash, stripe, &dir, &last_collision) && !stripe->dir_agg_buf_valid(&dir);
      },
      "the object to leave the aggregation buffer");
    // No read can come from the buffer now, so read until one comes from the RAM cache, bounded by the wait's own limit.
    wait_for(
      [=, this] {
        if (*reader != nullptr) {
          if ((*reader)->calls == 0) {
            return false;
          }
          *ram_hit = (*reader)->event == CACHE_EVENT_OPEN_READ && (*reader)->from_memory == 1 &&
                     ts::Metrics::Counter::load(cache_rsb.ram_cache_hits) > *hits;
          if (*ram_hit) {
            return true;
          }
        }
        StripeSM *stripe = caches[CACHE_FRAG_TYPE_HTTP]->key_to_stripe(&key->hash, key->hostname);
        *hits            = ts::Metrics::Counter::load(cache_rsb.ram_cache_hits);
        *reader          = new_reader(stripe, -1);
        cacheProcessor.open_read(*reader, key.get(), new_policy(_request.request_get()));
        return false;
      },
      "a read served from the RAM cache");
    // Cache threads take the stripe too, so wait for it to be free rather than expect it free at once.
    wait_for([=] { return mutex_free((*reader)->stripe->mutex.get()); }, "the stripe mutex to be free");
    then([=, this] {
      EXPECT(*ram_hit);
      EXPECT((*reader)->calls == 1);
      EXPECT(!(*reader)->held_here);
      EXPECT(!(*reader)->adopt);
    });
  }

  // 10. A reader waiting for a writer's next fragment read another object's fragment in its place, then ran out of retries
  // with the writer still going. The object is unfinished, so the reader must hear an error: EOS would tell a client that
  // does not know the object's size that it has all of it. The document is not bad, so its entry stays.
  {
    auto key    = std::make_shared<CacheKey>();
    auto writer = std::make_shared<Reader *>();
    auto reader = std::make_shared<Reader *>();
    auto entry  = std::make_shared<Entry>();
    auto write  = std::make_shared<CacheVC *>(nullptr);
    begin("10 retries for a writer run out");
    then([=, this] {
      HttpCacheKey http_key;
      rand_CacheKey(&http_key.hash);
      *key                  = http_key.hash;
      *writer               = new_reader(_stripe);
      (*writer)->keep_write = write.get();
      cacheProcessor.open_write(*writer, &http_key, CacheAlternateWrite::add());
    });
    wait_for([=] { return *write != nullptr; }, "the write to open");
    then([=, this] {
      CacheKey earliest;
      rand_CacheKey(&earliest);
      *entry  = insert_entry(_stripe, earliest, next_block());
      *reader = new_reader(_stripe);

      CacheVC *vc = new_read_vc(*reader, *key, *entry);
      rand_CacheKey(&vc->key);
      vc->earliest_key      = earliest;
      vc->earliest_ref      = StripeEngine::ref_to(entry->dir);
      vc->write_vc          = *write;
      vc->writer_lock_retry = cache_config_read_while_writer_max_retries;
      vc->vio.cont          = *reader;
      (*reader)->on_call    = [vc] { vc->do_io_close(EINVAL); };
      SET_CONTINUATION_HANDLER(vc, &CacheVC::openReadReadDone);
      deliver(vc, FragmentKind::BODY, {entry->dir, nullptr}, new_doc_buffer());
      EXPECT(probe_offset(_stripe, earliest) == dir_offset(&entry->dir));
    });
    wait_for([=] { return (*reader)->calls > 0; }, "the read to give up");
    then([=, this] {
      EXPECT((*reader)->calls == 1);
      EXPECT((*reader)->event == VC_EVENT_ERROR);
      EXPECT(!(*reader)->held_here);
      (*write)->do_io_close(EINVAL);
    });
  }

  // 12. With no entry for the key and no writer, a miss does not need the stripe lock, so it is reported at once while
  // another thread has that.
  enum class Operation { READ_HTTP, READ, LOOKUP };
  struct MissCase {
    char const *name;
    Operation   operation;
    int         event;
  };
  for (MissCase c : {
         MissCase{"12a miss, stripe busy",           Operation::READ_HTTP, CACHE_EVENT_OPEN_READ_FAILED},
         MissCase{"12b miss, stripe busy, not HTTP", Operation::READ,      CACHE_EVENT_OPEN_READ_FAILED},
         MissCase{"12c lookup miss, stripe busy",    Operation::LOOKUP,    CACHE_EVENT_LOOKUP_FAILED   },
  }) {
    begin(c.name);
    then([=, this] {
      HttpCacheKey key;
      rand_CacheKey(&key.hash);
      auto const       op     = c.operation == Operation::LOOKUP ? CacheOpType::Lookup : CacheOpType::Read;
      auto const       type   = c.operation == Operation::READ ? CACHE_FRAG_TYPE_NONE : CACHE_FRAG_TYPE_HTTP;
      StripeSM        *stripe = caches[type]->key_to_stripe(&key.hash, key.hostname);
      auto            &status = cache_rsb.status[static_cast<int>(op)];
      StripeLockHolder holder(stripe->mutex.get());
      REQUIRE(holder.held());
      int64_t const active     = ts::Metrics::Gauge::load(status.active);
      int64_t const failures   = ts::Metrics::Counter::load(status.failure);
      int64_t const contention = ts::Metrics::Counter::load(cache_rsb.stripe_lock_contention);
      Reader       *reader     = new_reader(stripe);
      Action       *action     = c.operation == Operation::READ_HTTP ?
                                   cacheProcessor.open_read(reader, &key, new_policy(_request.request_get())) :
                                 c.operation == Operation::READ ? cacheProcessor.open_read(reader, &key.hash, type) :
                                                                  cacheProcessor.lookup(reader, &key, type);
      EXPECT(action == ACTION_RESULT_DONE);
      EXPECT(reader->calls == 1);
      EXPECT(reader->event == c.event);
      EXPECT(reader->result == -ECACHE_NO_DOC);
      EXPECT(ts::Metrics::Gauge::load(status.active) == active);
      EXPECT(ts::Metrics::Counter::load(status.failure) == failures + 1);
      EXPECT(ts::Metrics::Counter::load(cache_rsb.stripe_lock_contention) == contention);
    });
  }

  // 13. The first document read for the key is corrupt, or for another key. That is found without the stripe lock, so the
  // engine takes it again to remove a corrupt entry and to look for the next entry. A test has no hook between the two
  // holds, so for a busy stripe it starts at the second.
  enum class Head { CORRUPT, FOREIGN };
  enum class Next { NONE, IN_RAM }; ///< Whether the key has another entry, whose document is the right one.
  enum class Stripe { FREE, BUSY, BUSY_ENTRY_REPLACED };
  constexpr bool IS_LOOKUP = true;
  constexpr bool IS_READ   = false;
  struct WrongHeadCase {
    char const *name;
    Head        head;
    Next        next;
    Stripe      stripe;
    bool        is_lookup;
    int         event;
  };
  for (WrongHeadCase c : {
         WrongHeadCase{"13a corrupt, no other entry",            Head::CORRUPT, Next::NONE,   Stripe::FREE,                IS_READ,
                       CACHE_EVENT_OPEN_READ_FAILED                                                                                                               },
         WrongHeadCase{"13b corrupt, then a hit",                Head::CORRUPT, Next::IN_RAM, Stripe::FREE,                IS_READ,   CACHE_EVENT_OPEN_READ       },
         WrongHeadCase{"13c collision, then a hit",              Head::FOREIGN, Next::IN_RAM, Stripe::FREE,                IS_READ,   CACHE_EVENT_OPEN_READ       },
         WrongHeadCase{"13d corrupt, stripe busy",               Head::CORRUPT, Next::NONE,   Stripe::BUSY,                IS_READ,   CACHE_EVENT_OPEN_READ_FAILED},
         WrongHeadCase{"13e corrupt, stripe busy, then a hit",   Head::CORRUPT, Next::IN_RAM, Stripe::BUSY,                IS_READ,
                       CACHE_EVENT_OPEN_READ                                                                                                                      },
         WrongHeadCase{"13f collision, stripe busy",             Head::FOREIGN, Next::NONE,   Stripe::BUSY,                IS_READ,
                       CACHE_EVENT_OPEN_READ_FAILED                                                                                                               },
         WrongHeadCase{"13g collision, stripe busy, then a hit", Head::FOREIGN, Next::IN_RAM, Stripe::BUSY,                IS_READ,
                       CACHE_EVENT_OPEN_READ                                                                                                                      },
         WrongHeadCase{"13h corrupt, replaced while busy",       Head::CORRUPT, Next::IN_RAM, Stripe::BUSY_ENTRY_REPLACED, IS_READ,
                       CACHE_EVENT_OPEN_READ                                                                                                                      },
         WrongHeadCase{"13i lookup, corrupt",                    Head::CORRUPT, Next::NONE,   Stripe::FREE,                IS_LOOKUP, CACHE_EVENT_LOOKUP_FAILED   },
         WrongHeadCase{"13j lookup, collision, then a hit",      Head::FOREIGN, Next::IN_RAM, Stripe::FREE,                IS_LOOKUP,
                       CACHE_EVENT_LOOKUP                                                                                                                         },
  }) {
    auto key    = std::make_shared<CacheKey>();
    auto reader = std::make_shared<Reader *>();
    auto first  = std::make_shared<Entry>();
    auto next   = std::make_shared<int64_t>(0);
    auto gauges = std::make_shared<Gauges>();
    begin(c.name);
    then([=, this] {
      rand_CacheKey(key.get());
      CacheKey foreign;
      rand_CacheKey(&foreign);

      // Another entry for the key, with its document in the RAM cache so that no read of the disk is needed.
      auto add_next = [&] {
        off_t const block = next_block();
        SCOPED_MUTEX_LOCK(lock, _stripe->mutex, this_ethread());
        Dir dir = first->dir;
        dir_set_offset(&dir, block + 1);
        Ptr<IOBufferData> data = make_http_doc(*key);
        // The second put is for a RAM cache that only admits what it has seen before.
        for (int i = 0; i < 2; ++i) {
          _stripe->ram_cache->put(key.get(), data.get(), reinterpret_cast<Doc *>(data->data())->len, false, block + 1);
        }
        REQUIRE(_stripe->directory.insert(key.get(), _stripe, &dir));
        *next = block + 1;
      };

      *first = insert_entry(_stripe, *key, next_block());
      if (c.next == Next::IN_RAM && c.stripe != Stripe::BUSY_ENTRY_REPLACED) {
        add_next();
      }
      *reader                = new_reader(_stripe);
      *gauges                = read_gauges(_stripe);
      Ptr<IOBufferData> data = make_http_doc(c.head == Head::FOREIGN ? foreign : *key);
      if (c.head == Head::CORRUPT) {
        reinterpret_cast<Doc *>(data->data())->magic = DOC_CORRUPT;
      }
      CacheVC *vc  = new_read_vc(*reader, *key, *first);
      vc->f.lookup = c.is_lookup;
      SET_CONTINUATION_HANDLER(vc, &CacheVC::openReadStartHead);
      if (c.stripe == Stripe::FREE) {
        deliver(vc, FragmentKind::HEAD, *first, data);
        return;
      }

      using enum StripeEngine::Search::Next;
      StripeLockHolder holder(_stripe->mutex.get());
      REQUIRE(holder.held());
      int const ret = deliver(vc, FragmentKind::HEAD, *first, data, c.head == Head::CORRUPT ? CORRUPT : FIND);
      EXPECT(ret == EVENT_CONT);
      EXPECT((*reader)->calls == 0);
      EXPECT(vc->fragment_read.is_waiting());
      holder.release();
      if (c.stripe == Stripe::BUSY_ENTRY_REPLACED) {
        SCOPED_MUTEX_LOCK(lock, _stripe->mutex, this_ethread());
        bool const is_removed = _stripe->directory.remove(key.get(), _stripe, &first->dir);
        EXPECT(is_removed);
        add_next();
      }
    });
    wait_for([=] { return (*reader)->calls > 0; }, "the read to end");
    then([=, this] {
      EXPECT((*reader)->calls == 1);
      EXPECT((*reader)->event == c.event);
      EXPECT(!(*reader)->held_here);
      EXPECT(read_gauges(_stripe) == *gauges);

      // A corrupt entry goes. One for another object stays, as does the good one.
      SCOPED_MUTEX_LOCK(lock, _stripe->mutex, this_ethread());
      std::set<int64_t> expected;
      if (c.head == Head::FOREIGN) {
        expected.insert(dir_offset(&first->dir));
      }
      if (*next != 0) {
        expected.insert(*next);
      }
      std::set<int64_t> found;
      Dir               dir;
      Dir const        *last_collision = nullptr;
      dir_clear(&dir);
      for (int i = 0; i < 3 && _stripe->directory.probe(key.get(), _stripe, &dir, &last_collision); ++i) {
        found.insert(dir_offset(&dir));
      }
      EXPECT(found == expected);
    });
  }

  // 14. A document in the RAM cache is read without the stripe lock, so while another thread has that. The rest of what is
  // needed to know that is as before: with a writer, or if the document isn't there after all, the read waits for the lock.
  enum class Ram { LRU, LRU_COPY, S3FIFO, S3FIFO_COPY, CLFUS, CLFUS_COPY, CLFUS_COMPRESSED };
  enum class Stored { GOOD, BAD_HEADERS, LATE }; ///< LATE is once the read already waits.
  struct RamHitCase {
    char const *name;
    Operation   operation;
    Ram         ram;
    Stored      stored;
    bool        has_writer;
    int         event; ///< What the client is told while the lock is held, or 0 if it has to wait.
  };
  constexpr bool HAS_WRITER = true, NO_WRITER = false;
  for (RamHitCase c : {
         RamHitCase{"14a RAM hit, stripe busy, LRU",      Operation::READ_HTTP, Ram::LRU,              Stored::GOOD,        NO_WRITER,
                    CACHE_EVENT_OPEN_READ                                                                                                                    },
         RamHitCase{"14b the same, LRU copy",             Operation::READ_HTTP, Ram::LRU_COPY,         Stored::GOOD,        NO_WRITER,  CACHE_EVENT_OPEN_READ},
         RamHitCase{"14c the same, S3-FIFO",              Operation::READ_HTTP, Ram::S3FIFO,           Stored::GOOD,        NO_WRITER,  CACHE_EVENT_OPEN_READ},
         RamHitCase{"14d the same, S3-FIFO copy",         Operation::READ_HTTP, Ram::S3FIFO_COPY,      Stored::GOOD,        NO_WRITER,
                    CACHE_EVENT_OPEN_READ                                                                                                                    },
         RamHitCase{"14e the same, CLFUS",                Operation::READ_HTTP, Ram::CLFUS,            Stored::GOOD,        NO_WRITER,  CACHE_EVENT_OPEN_READ},
         RamHitCase{"14f the same, CLFUS copy",           Operation::READ_HTTP, Ram::CLFUS_COPY,       Stored::GOOD,        NO_WRITER,
                    CACHE_EVENT_OPEN_READ                                                                                                                    },
         RamHitCase{"14g the same, CLFUS compressed",     Operation::READ_HTTP, Ram::CLFUS_COMPRESSED, Stored::GOOD,        NO_WRITER,
                    CACHE_EVENT_OPEN_READ                                                                                                                    },
         RamHitCase{"14h RAM hit, stripe busy, not HTTP", Operation::READ,      Ram::LRU,              Stored::GOOD,        NO_WRITER,
                    CACHE_EVENT_OPEN_READ                                                                                                                    },
         RamHitCase{"14i RAM hit, stripe busy, lookup",   Operation::LOOKUP,    Ram::LRU,              Stored::GOOD,        NO_WRITER,  CACHE_EVENT_LOOKUP   },
         RamHitCase{"14j RAM hit, with a writer",         Operation::READ_HTTP, Ram::LRU,              Stored::GOOD,        HAS_WRITER, 0                    },
         RamHitCase{"14k RAM miss at first, LRU",         Operation::READ_HTTP, Ram::LRU,              Stored::LATE,        NO_WRITER,  0                    },
         RamHitCase{"14l RAM miss at first, S3-FIFO",     Operation::READ_HTTP, Ram::S3FIFO,           Stored::LATE,        NO_WRITER,  0                    },
         RamHitCase{"14m RAM miss at first, CLFUS",       Operation::READ_HTTP, Ram::CLFUS,            Stored::LATE,        NO_WRITER,  0                    },
         RamHitCase{"14n bad headers, CLFUS compressed",  Operation::READ_HTTP, Ram::CLFUS_COMPRESSED, Stored::BAD_HEADERS,
                    NO_WRITER,                                                                                                          0                    },
  }) {
    auto key    = std::make_shared<HttpCacheKey>();
    auto reader = std::make_shared<Reader *>();
    auto action = std::make_shared<Action *>(nullptr);
    auto misses = std::make_shared<int64_t>(0);
    auto saved  = std::make_shared<std::pair<RamCache *, int>>();
    begin(c.name);
    then([=, this] {
      bool const is_copy =
        c.ram == Ram::LRU_COPY || c.ram == Ram::S3FIFO_COPY || c.ram == Ram::CLFUS_COPY || c.ram == Ram::CLFUS_COMPRESSED;
      bool const is_clfus = c.ram == Ram::CLFUS || c.ram == Ram::CLFUS_COPY || c.ram == Ram::CLFUS_COMPRESSED;
      bool const is_lru   = c.ram == Ram::LRU || c.ram == Ram::LRU_COPY;
      do {
        rand_CacheKey(&key->hash);
      } while (caches[CACHE_FRAG_TYPE_HTTP]->key_to_stripe(&key->hash, key->hostname) != _stripe);

      // It is only replaced for this case, and kept, as the entries are not all freed.
      static std::vector<RamCache *> &all = *new std::vector<RamCache *>;
      *saved                              = {_stripe->ram_cache, cache_config_ram_cache_compress};
      RamCache *ram_cache = all.emplace_back(is_clfus ? new_RamCacheCLFUS() : is_lru ? new_RamCacheLRU() : new_RamCacheS3FIFO());
      ram_cache->init(1 << 20, _stripe);

      Entry const       entry = insert_entry(_stripe, key->hash, next_block());
      Ptr<IOBufferData> data  = make_http_doc(key->hash, -1, {}, is_copy);
      Doc              *doc   = reinterpret_cast<Doc *>(data->data());
      if (c.stored == Stored::BAD_HEADERS) {
        doc->hlen = sizeof(HTTPCacheAlt) / 2;
      }
      if (c.operation == Operation::READ) {
        doc->doc_type = CACHE_FRAG_TYPE_NONE;
      }
      auto put = [=] {
        // The second is for the seen filter.
        for (int i = 0; i < 2; ++i) {
          ram_cache->put(&key->hash, data.get(), doc->len, is_copy, dir_offset(&entry.dir));
        }
      };
      if (c.stored != Stored::LATE) {
        put();
      }
      // What this does is only for a cache that has this set from the start, so it isn't for init().
      cache_config_ram_cache_compress = is_copy ? CACHE_COMPRESSION_FASTLZ : CACHE_COMPRESSION_NONE;
      if (c.ram == Ram::CLFUS_COMPRESSED) {
        // A pass stops at the last entry without compressing it.
        CacheKey other;
        rand_CacheKey(&other);
        for (int i = 0; i < 2; ++i) {
          ram_cache->put(&other, data.get(), doc->len, is_copy, 1);
        }
        static_cast<RamCacheCLFUS *>(ram_cache)->compress_entries(this_ethread());
        Ptr<IOBufferData> check;
        EXPECT(ram_cache->get(&key->hash, &check, dir_offset(&entry.dir)) == RAM_HIT_COMPRESS_FASTLZ);
      }
      {
        SCOPED_MUTEX_LOCK(lock, _stripe->mutex, this_ethread());
        _stripe->ram_cache = ram_cache;
      }
      if (c.has_writer) {
        ++_stripe->open_dir.occupancy[OpenDir::index_of(key->hash)];
      }

      StripeLockHolder holder(_stripe->mutex.get());
      REQUIRE(holder.held());
      int64_t const hits       = ts::Metrics::Counter::load(cache_rsb.ram_cache_hits);
      int64_t const contention = ts::Metrics::Counter::load(cache_rsb.stripe_lock_contention);
      *misses                  = ts::Metrics::Counter::load(cache_rsb.ram_cache_misses);
      *reader                  = new_reader(_stripe, -1);
      *action                  = c.operation == Operation::READ_HTTP ?
                                   cacheProcessor.open_read(*reader, key.get(), new_policy(_request.request_get())) :
                                 c.operation == Operation::READ ? cacheProcessor.open_read(*reader, &key->hash, CACHE_FRAG_TYPE_NONE) :
                                                                  cacheProcessor.lookup(*reader, key.get(), CACHE_FRAG_TYPE_HTTP);
      if (c.event != 0) {
        EXPECT((*reader)->calls == 1);
        EXPECT((*reader)->event == c.event);
        EXPECT(*action == ACTION_RESULT_DONE);
        EXPECT(ts::Metrics::Counter::load(cache_rsb.ram_cache_hits) == hits + 1);
        EXPECT(ts::Metrics::Counter::load(cache_rsb.stripe_lock_contention) == contention);
      } else {
        EXPECT((*reader)->calls == 0);
        EXPECT(*action != ACTION_RESULT_DONE);
      }
      // It is looked for again with the lock, so it isn't a miss yet.
      EXPECT(ts::Metrics::Counter::load(cache_rsb.ram_cache_misses) == *misses);
      if (c.stored == Stored::LATE) {
        put();
      }
      if (c.has_writer) {
        --_stripe->open_dir.occupancy[OpenDir::index_of(key->hash)];
      }
    });
    wait_for([=] { return (*reader)->calls > 0; }, "the read to end");
    then([=, this] {
      EXPECT((*reader)->calls == 1);
      EXPECT(!(*reader)->held_here);
      if (c.stored != Stored::BAD_HEADERS) {
        EXPECT((*reader)->event == (c.operation == Operation::LOOKUP ? CACHE_EVENT_LOOKUP : CACHE_EVENT_OPEN_READ));
        EXPECT((c.operation == Operation::LOOKUP || (*reader)->from_memory == 1));
      } else {
        EXPECT((*reader)->event == CACHE_EVENT_OPEN_READ_FAILED);
        EXPECT(probe_offset(_stripe, key->hash) == 0);
      }
      SCOPED_MUTEX_LOCK(lock, _stripe->mutex, this_ethread());
      _stripe->ram_cache              = saved->first;
      cache_config_ram_cache_compress = saved->second;
    });
  }

  // 19. The head is where the next aggregation buffer goes. It is too late for a client's read to have it evacuated, so that
  // misses. A writer replaces the head, and has to get the alternates in it.
  for (bool const is_for_client : {true, false}) {
    begin(is_for_client ? "19 aggregation window, client" : "19 aggregation window, writer");
    then([=, this] {
      SCOPED_MUTEX_LOCK(lock, _stripe->mutex, this_ethread());
      CacheKey key;
      rand_CacheKey(&key);
      int64_t const        block = (_stripe->directory.header->agg_pos - _stripe->start + AGG_SIZE / 2) / CACHE_BLOCK_SIZE;
      StripeEngine::Search search;
      dir_clear(&search.dir);
      dir_set_offset(&search.dir, block);
      dir_set_phase(&search.dir, !_stripe->directory.header->phase);
      dir_set_head(&search.dir, true);
      dir_set_approx_size(&search.dir, DOC_BUFFER_SIZE);
      REQUIRE(_stripe->dir_valid(&search.dir));
      REQUIRE(!_stripe->dir_agg_valid(&search.dir));
      REQUIRE(_stripe->directory.insert(&key, _stripe, &search.dir));
      REQUIRE(_stripe->directory.probe(&key, _stripe, &search.dir, &search.last_collision));
      search.buf    = make_http_doc(key);
      search.nbytes = DOC_BUFFER_SIZE;
      search.next   = StripeEngine::Search::Next::CHECK;

      FragmentRead read;
      read.key           = key;
      read.kind          = FragmentKind::HEAD;
      read.is_for_client = is_for_client;
      bool const is_done = _stripe->stripe_engine.resume(read, std::move(search));
      EXPECT(is_done);
      EXPECT(read.status == (is_for_client ? FragmentStatus::ABSENT : FragmentStatus::FOUND));
    });
  }

  // 20. Both alternates have lost their bodies. The read rewrites the header block without the one it chose, starts over,
  // chooses the other, and with none left removes the entry. A plugin's selection hook sees each choice, never with the
  // stripe lock held. This case is last, as the hook stays installed.
  {
    auto key    = std::make_shared<CacheKey>();
    auto reader = std::make_shared<Reader *>();
    auto gauges = std::make_shared<Gauges>();
    begin("20 missing bodies, selection hook");
    then([=, this] {
      http_global_hooks->append(TS_HTTP_SELECT_ALT_HOOK, new INKContInternal(select_alt_hook, nullptr));
      rand_CacheKey(key.get());
      Entry const entry = insert_entry(_stripe, *key, next_block());
      *gauges           = read_gauges(_stripe);
      *reader           = new_reader(_stripe);
      start_head(*reader, *key, entry, make_missing_bodies_doc(*key));
    });
    wait_for([=] { return (*reader)->calls > 0; }, "the read to fail");
    then([=, this] {
      EXPECT((*reader)->calls == 1);
      EXPECT((*reader)->event == CACHE_EVENT_OPEN_READ_FAILED);
      EXPECT((*reader)->result == -ECACHE_NO_DOC);
      // Two alternates the first time, one the second.
      EXPECT(select_alt_seen.calls == 3);
      EXPECT(select_alt_seen.calls_held == 0);
      EXPECT(probe_offset(_stripe, *key) == 0);
      EXPECT(read_gauges(_stripe) == *gauges);
    });
  }
}

#undef EXPECT

TEST_CASE("openReadStartHead")
{
  init_cache(0);

  OpenReadStartHeadTest *init = new OpenReadStartHeadTest;

  this_ethread()->schedule_imm(init);
  this_thread()->execute();
}
