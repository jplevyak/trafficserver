/** @file

  Keeps a stripe busy.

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

#include "../P_CacheInternal.h"

#include <chrono>
#include <condition_variable>
#include <mutex>
#include <thread>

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
