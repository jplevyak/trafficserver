/** @file

  What every CacheStore must do, checked on the disk cache and on a store in memory.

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
#include "MemoryStore.h"

#include "tscore/InkErrno.h"

#include <string>
#include <vector>

int  cache_vols           = 1;
bool reuse_existing_cache = false;

namespace
{
constexpr char const      *URL        = "http://store.example.com/object";
constexpr std::string_view VARIANT    = "X-Variant"; ///< The request field that alternates vary on.
constexpr std::string_view GENERATION = "X-Generation";

constexpr int64_t EMPTY  = 0;
constexpr int64_t SMALL  = 2 * 1024;        ///< Fits in one fragment with the metadata.
constexpr int64_t LARGE  = 3 * 1024 * 1024; ///< Takes several fragments.
constexpr int64_t ABSENT = -1;              ///< The operation does not find the object.

/// How long to wait before looking again for a change that the store makes after the write that caused it is closed.
constexpr ink_hrtime POLL_INTERVAL = HRTIME_MSECONDS(20);
constexpr int        MAX_POLLS     = 250;

enum class Op {
  WRITE,         ///< Add an alternate.
  ABORT,         ///< Write part of an alternate, then close it with an error.
  BUSY,          ///< Check that a second write fails while one is open.
  READ,          ///< Check the metadata and body of the alternate that is selected.
  UPDATE_HEADER, ///< Replace the metadata of an alternate and keep its body.
  REPLACE,       ///< Replace an alternate with its body.
  DELETE,        ///< Remove one alternate.
  LOOKUP,
  REMOVE,
  SCAN, ///< Check how many alternates of the object a scan offers.
};

struct Step {
  char const *description;
  Op          op;
  char const *variant;    ///< The alternate to act on.
  char const *generation; ///< Tells versions of an alternate apart.
  int64_t     size;       ///< The length of the body to write or expected, or ABSENT. For a scan, how many alternates.
};

// The steps run in order on one object, so each depends on those before it.
constexpr Step STEPS[] = {
  {"a missing object is not found",              Op::LOOKUP,        "a", "",  ABSENT},
  {"a missing object is not read",               Op::READ,          "a", "",  ABSENT},
  {"a missing object is not removed",            Op::REMOVE,        "a", "",  ABSENT},
  {"an aborted write is started",                Op::ABORT,         "a", "0", LARGE },
  {"an aborted write leaves nothing",            Op::READ,          "a", "",  ABSENT},
  {"a small object is written",                  Op::WRITE,         "a", "1", SMALL },
  {"a small object is read",                     Op::READ,          "a", "1", SMALL },
  {"a stored object is found",                   Op::LOOKUP,        "a", "",  SMALL },
  {"another variant is not selected",            Op::READ,          "b", "",  ABSENT},
  {"a second alternate is written",              Op::WRITE,         "b", "1", LARGE },
  {"a second alternate is read",                 Op::READ,          "b", "1", LARGE },
  {"a second alternate leaves the first",        Op::READ,          "a", "1", SMALL },
  {"a scan offers both alternates",              Op::SCAN,          "",  "",  2     },
  {"a writer keeps out another",                 Op::BUSY,          "a", "",  ABSENT},
  {"a header is updated",                        Op::UPDATE_HEADER, "b", "2", LARGE },
  {"a header update keeps the body",             Op::READ,          "b", "2", LARGE },
  {"a header update leaves the other alternate", Op::READ,          "a", "1", SMALL },
  {"an alternate is replaced",                   Op::REPLACE,       "a", "3", LARGE },
  {"a replaced alternate has the new body",      Op::READ,          "a", "3", LARGE },
  {"a replaced alternate is not kept twice",     Op::SCAN,          "",  "",  2     },
  {"one alternate is deleted",                   Op::DELETE,        "a", "",  ABSENT},
  {"a deleted alternate is not read",            Op::READ,          "a", "",  ABSENT},
  {"a deleted alternate leaves the other",       Op::READ,          "b", "2", LARGE },
  {"an empty alternate is written",              Op::WRITE,         "c", "1", EMPTY },
  {"an empty alternate is read",                 Op::READ,          "c", "1", EMPTY },
  {"an object is removed",                       Op::REMOVE,        "",  "",  SMALL },
  {"a removed object is not found",              Op::LOOKUP,        "a", "",  ABSENT},
  {"a removed object is not read",               Op::READ,          "b", "",  ABSENT},
};

/// Runs STEPS on the store that cacheProcessor uses for HTTP.
class StoreTest : public Continuation
{
public:
  StoreTest(char const *store, Continuation *next)
    : Continuation(new_ProxyMutex()), _store(store), _next(next), _buffer(new_MIOBuffer(BUFFER_SIZE_INDEX_32K))
  {
    SET_HANDLER(&StoreTest::start_step);
  }

  ~StoreTest() override
  {
    free_MIOBuffer(_buffer);
    _info.destroy();
    _found.destroy();
  }

  int
  start_step(int /* event ATS_UNUSED */, void * /* data ATS_UNUSED */)
  {
    if (_index == std::size(STEPS)) {
      this_ethread()->schedule_imm(_next);
      delete this;
      return EVENT_DONE;
    }

    Step const &step = STEPS[_index];
    _make_info(step);
    _key   = generate_key(_info);
    _count = 0;
    switch (step.op) {
    case Op::WRITE:
    case Op::ABORT:
    case Op::BUSY:
      _open_write(CacheAlternateWrite::add());
      break;
    case Op::READ:
    case Op::UPDATE_HEADER:
    case Op::REPLACE:
    case Op::DELETE:
      // An update starts from the alternate it reads.
      SET_HANDLER(&StoreTest::read_event);
      _policy.reset(_info.request_get(), &_params);
      cacheProcessor.open_read(this, &_key, &_policy);
      break;
    case Op::LOOKUP:
      SET_HANDLER(&StoreTest::status_event);
      cacheProcessor.lookup(this, &_key);
      break;
    case Op::REMOVE:
      SET_HANDLER(&StoreTest::status_event);
      cacheProcessor.remove(this, &_key);
      break;
    case Op::SCAN:
      SET_HANDLER(&StoreTest::scan_event);
      cacheProcessor.scan(this, std::string_view{}, 1024 * 1024 * 1024);
      break;
    }
    return EVENT_DONE;
  }

  int
  status_event(int event, void * /* data ATS_UNUSED */)
  {
    bool const is_found = event == CACHE_EVENT_LOOKUP || event == CACHE_EVENT_REMOVE;
    return _finish(is_found == (STEPS[_index].size != ABSENT), "status");
  }

  int
  scan_event(int event, void *data)
  {
    switch (event) {
    case CACHE_EVENT_SCAN_OBJECT:
      if (static_cast<HTTPInfo *>(data)->request_get()->host_get() == "store.example.com") {
        ++_count;
      }
      return CACHE_SCAN_RESULT_CONTINUE;
    case CACHE_EVENT_SCAN_DONE:
      return _finish(_count == STEPS[_index].size, "scan");
    default:
      return CACHE_SCAN_RESULT_CONTINUE;
    }
  }

  int
  write_event(int event, void *data)
  {
    Step const &step = STEPS[_index];
    switch (event) {
    case CACHE_EVENT_OPEN_WRITE:
      _vc = static_cast<CacheVConnection *>(data);
      if (step.op == Op::BUSY) {
        SET_HANDLER(&StoreTest::busy_event);
        cacheProcessor.open_write(this, &_key, CacheAlternateWrite::add());
        return EVENT_DONE;
      }
      if (step.op != Op::DELETE) {
        cache_set_http_info(_vc, &_info);
      }
      if (step.op == Op::DELETE || step.op == Op::UPDATE_HEADER || step.size == EMPTY) {
        _close();
        return _finish(true, "write");
      }
      _buffer->write(_body(step), step.op == Op::ABORT ? step.size / 2 : step.size);
      _vc->do_io_write(this, step.size, _reader);
      return EVENT_DONE;
    case VC_EVENT_WRITE_READY:
      if (step.op == Op::ABORT && _reader->read_avail() == 0) {
        _close(1);
        return _finish(true, "abort");
      }
      static_cast<VIO *>(data)->reenable();
      return EVENT_DONE;
    case VC_EVENT_WRITE_COMPLETE:
      _close();
      return _finish(true, "write");
    default:
      // The write before this one may not be finished with the object yet.
      return _finish(false, "write failed");
    }
  }

  int
  busy_event(int event, void *data)
  {
    bool const is_busy = event == CACHE_EVENT_OPEN_WRITE_FAILED && data == reinterpret_cast<void *>(-ECACHE_DOC_BUSY);
    if (event == CACHE_EVENT_OPEN_WRITE) {
      static_cast<CacheVConnection *>(data)->do_io_close(1);
    }
    _close(1);
    return _finish(is_busy, "busy");
  }

  int
  read_event(int event, void *data)
  {
    Step const &step = STEPS[_index];
    switch (event) {
    case CACHE_EVENT_OPEN_READ: {
      _vc            = static_cast<CacheVConnection *>(data);
      HTTPInfo *info = cache_http_info(_vc);
      if (step.op != Op::READ) {
        _found.destroy();
        _found.copy(info);
        _close();
        _open_write(CacheAlternateWrite::update(http_alternate(_found)));
        return EVENT_DONE;
      }
      if (step.size == ABSENT || info->response_get()->value_get(GENERATION) != step.generation ||
          info->object_size_get() != step.size || _vc->get_object_size() != step.size) {
        _close();
        return _finish(false, "metadata");
      }
      if (step.size == EMPTY) {
        _close();
        return _finish(true, "read");
      }
      _vc->do_io_read(this, step.size, _buffer);
      return EVENT_DONE;
    }
    case VC_EVENT_READ_READY:
    case VC_EVENT_READ_COMPLETE:
      while (_reader->is_read_avail_more_than(0)) {
        auto const part = _reader->block_read_view();
        if (memcmp(part.data(), _body(step) + _count, part.size()) != 0) {
          _close();
          return _finish(false, "body");
        }
        _count += part.size();
        _reader->consume(part.size());
      }
      if (event == VC_EVENT_READ_COMPLETE) {
        _close();
        return _finish(_count == step.size, "length");
      }
      static_cast<VIO *>(data)->reenable();
      return EVENT_DONE;
    case CACHE_EVENT_OPEN_READ_RWW:
      return EVENT_DONE;
    case CACHE_EVENT_OPEN_READ_FAILED:
      return _finish(step.op == Op::READ && step.size == ABSENT, "read");
    default:
      _close();
      return _finish(false, "read error");
    }
  }

private:
  /// The body for a step. It differs between variants and generations of the same size.
  static char const *
  _body(Step const &step)
  {
    // A header update keeps the body of the generation before it.
    char const generation = step.generation[0] == '2' ? '1' : step.generation[0];
    return GLOBAL_DATA + step.variant[0] * 100 + generation;
  }

  void
  _make_info(Step const &step)
  {
    _info.destroy();
    _info.create();
    build_hdrs(_info, URL);
    _info.request_get()->value_set(VARIANT, step.variant);
    HTTPHdr *response = _info.response_get();
    response->value_set(static_cast<std::string_view>(MIME_FIELD_VARY), VARIANT);
    response->value_set(GENERATION, step.generation);
    if (step.size != ABSENT) {
      response->value_set_int64(static_cast<std::string_view>(MIME_FIELD_CONTENT_LENGTH), step.size);
    }
  }

  void
  _open_write(CacheAlternateWrite const &write)
  {
    SET_HANDLER(&StoreTest::write_event);
    cacheProcessor.open_write(this, &_key, write);
  }

  void
  _close(int error = -1)
  {
    _vc->do_io_close(error);
    _vc = nullptr;
  }

  /** End a step, or try it again if it failed: a store can finish a write after it is closed.
      @param[in] what The part of the step that has the result.
   */
  int
  _finish(bool is_ok, char const *what)
  {
    _reader->consume(_reader->read_avail());
    SET_HANDLER(&StoreTest::start_step);
    if (!is_ok && ++_polls < MAX_POLLS) {
      this_ethread()->schedule_in(this, POLL_INTERVAL);
      return EVENT_DONE;
    }
    CAPTURE(_store, STEPS[_index].description, what);
    CHECK(is_ok);
    ++_index;
    _polls = 0;
    this_ethread()->schedule_imm(this);
    return EVENT_DONE;
  }

  char const            *_store;
  Continuation          *_next;
  MIOBuffer             *_buffer;
  IOBufferReader        *_reader = _buffer->alloc_reader();
  CacheVConnection      *_vc     = nullptr;
  HttpCacheKey           _key;
  HTTPInfo               _info;  ///< The metadata to write, or the request to read with.
  HTTPInfo               _found; ///< A copy of the alternate to update.
  MockHttpConfigAccessor _params;
  MockReadPolicy         _policy;
  size_t                 _index = 0;
  int                    _polls = 0;
  int64_t                _count = 0; ///< Bytes read, or alternates scanned.
};

/// Makes a store the one for HTTP, then goes on.
class UseStore : public Continuation
{
public:
  UseStore(CacheStore *store, Continuation *next) : Continuation(new_ProxyMutex()), _store(store), _next(next)
  {
    SET_HANDLER(&UseStore::use);
  }

  int
  use(int /* event ATS_UNUSED */, void * /* data ATS_UNUSED */)
  {
    cacheProcessor.set_store(CACHE_FRAG_TYPE_HTTP, _store);
    this_ethread()->schedule_imm(_next);
    delete this;
    return EVENT_DONE;
  }

private:
  CacheStore   *_store;
  Continuation *_next;
};

class StoreInit : public CacheInit
{
public:
  explicit StoreInit(MemoryStore *memory) : _memory(memory) {}

  int
  cache_init_success_callback(int /* event ATS_UNUSED */, void * /* data ATS_UNUSED */) override
  {
    auto *done   = new UseStore(nullptr, new TerminalTest());
    auto *memory = new UseStore(_memory, new StoreTest("memory", done));
    this_ethread()->schedule_imm(new StoreTest("disk", memory));
    delete this;
    return 0;
  }

private:
  MemoryStore *_memory;
};
} // namespace

TEST_CASE("Every store keeps the alternates of an object", "[cache][store]")
{
  MemoryStore memory;
  init_cache(256 * 1024 * 1024);
  this_ethread()->schedule_imm(new StoreInit(&memory));
  this_ethread()->execute();
}
