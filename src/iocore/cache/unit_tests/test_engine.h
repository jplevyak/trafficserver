/** @file

  What the cache has to do with any engine for the fragments.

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

#include "test_objects.h"

#include <functional>
#include <memory>
#include <utility>
#include <vector>

/// Writes, reads, changes, scans and removes objects that are stored by an engine of the caller.
class EngineScript : public ScriptBase
{
public:
  /** @param[in] make_engine Makes one engine, for all of the cache.
      @param[in] can_scan Whether the engine finds what it has without a key.
   */
  explicit EngineScript(std::function<std::unique_ptr<FragmentEngine>()> make_engine, bool can_scan = true)
    : _make_engine(std::move(make_engine)), _can_scan(can_scan)
  {
  }

  int
  cache_init_success_callback(int /* event ATS_UNUSED */, void * /* data ATS_UNUSED */) override
  {
    _then([this] {
      _engine = _make_engine();
      _use([this](StripeSM *) { return _engine.get(); });
      return true;
    });
    for (Object *object : {&_small, &_large, &_html}) {
      _read(*object, CACHE_EVENT_OPEN_READ_FAILED);
      _write(*object);
      _read(*object, VC_EVENT_READ_COMPLETE);
    }
    // The second alternate is read with the first, which it leaves as it was.
    _write(_image);
    for (Object *object : {&_html, &_image, &_small, &_large}) {
      _read(*object, VC_EVENT_READ_COMPLETE);
    }
    _scan(_can_scan ? 4 : 0);
    // To write an object again replaces it.
    _then([this] { return _large.write(CacheAlternateWrite::add()), true; });
    _then([this] { return _large.is_done(); });
    _read(_large, VC_EVENT_READ_COMPLETE);

    for (Object *object : {&_small, &_large, &_html}) {
      _remove(*object, CACHE_EVENT_REMOVE);
      _read(*object, CACHE_EVENT_OPEN_READ_FAILED);
      _remove(*object, CACHE_EVENT_REMOVE_FAILED);
    }
    _read(_image, CACHE_EVENT_OPEN_READ_FAILED);
    _scan(0);
    _write(_small);
    _read(_small, VC_EVENT_READ_COMPLETE);

    _then([this] {
      for (int i = 0; i < gnstripes; ++i) {
        SCOPED_MUTEX_LOCK(lock, gstripes[i]->mutex, this_ethread());
        CHECK(gstripes[i]->directory.entries_used() == 0);
      }
      _use([](StripeSM *stripe) { return &stripe->stripe_engine; });
      _reader.reset();
      _engine.reset();
      return true;
    });
    this->_run();
    return 0;
  }

private:
  static constexpr int64_t SMALL = 2 * 1024;        ///< Is stored in the head.
  static constexpr int64_t LARGE = 3 * 1024 * 1024; ///< Has several fragments after the head.

  class ScanCounter : public Continuation
  {
  public:
    explicit ScanCounter(ProxyMutex *mutex) : Continuation(mutex) { SET_HANDLER(&ScanCounter::handle); }

    int
    handle(int event, void * /* data ATS_UNUSED */)
    {
      if (event == CACHE_EVENT_SCAN_OBJECT) {
        ++n_offered;
      } else if (event != CACHE_EVENT_SCAN) {
        last_event = event;
      }
      return CACHE_SCAN_RESULT_CONTINUE;
    }

    int n_offered  = 0;
    int last_event = 0;
  };

  template <typename F>
  static void
  _use(F engine_for)
  {
    for (int i = 0; i < gnstripes; ++i) {
      gstripes[i]->shard.fragments = engine_for(gstripes[i]);
    }
  }

  void
  _write(Object &object)
  {
    _then([&object] { return object.write(), true; });
    _then([&object] { return object.is_done(); });
    _then([&object] {
      CAPTURE(object.url);
      CHECK(object.last_event == VC_EVENT_WRITE_COMPLETE);
      return true;
    });
  }

  void
  _read(Object &object, int last_event)
  {
    _then([&object, this] {
      _reader = std::make_unique<Reader>(this->mutex.get(), object);
      _reader->start();
      return true;
    });
    _then([this] { return _reader->last_event != 0; });
    _then([&object, this, last_event] {
      CAPTURE(object.url, object.size);
      CHECK(_reader->last_event == last_event);
      CHECK(_reader->n_read == (last_event == VC_EVENT_READ_COMPLETE ? object.size : 0));
      return true;
    });
  }

  void
  _remove(Object &object, int last_event)
  {
    _then([&object, this] {
      _remover = std::make_unique<Remover>(this->mutex.get());
      cacheProcessor.remove(_remover.get(), &object.key);
      return true;
    });
    _then([this] { return _remover->last_event != 0; });
    _then([this, last_event] {
      CHECK(_remover->last_event == last_event);
      return true;
    });
  }

  /// A scan offers each alternate of what is stored once.
  void
  _scan(int n_alternates)
  {
    _then([this] {
      _counter = std::make_unique<ScanCounter>(this->mutex.get());
      cacheProcessor.scan(_counter.get(), std::string_view{}, 1024 * 1024 * 1024);
      return true;
    });
    _then([this] { return _counter->last_event != 0; });
    _then([this, n_alternates] {
      CHECK(_counter->last_event == CACHE_EVENT_SCAN_DONE);
      CHECK(_counter->n_offered == n_alternates * gnstripes);
      return true;
    });
  }

  std::function<std::unique_ptr<FragmentEngine>()> _make_engine;
  bool                                             _can_scan;
  std::unique_ptr<FragmentEngine>                  _engine;
  std::unique_ptr<Reader>                          _reader;
  std::unique_ptr<Remover>                         _remover;
  std::unique_ptr<ScanCounter>                     _counter;

  Object _small{"http://www.example.com/small", SMALL};
  Object _large{"http://www.example.com/large", LARGE};
  Object _html{"http://www.example.com/alternates", LARGE, "text/html"};
  Object _image{"http://www.example.com/alternates", SMALL, "image/jpeg"};
};
