/** @file

  Tests that the bodies of the alternates of an object end where they should.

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

#define LARGE_FILE

#include "test_objects.h"

#include <memory>

int  cache_vols           = 1;
bool reuse_existing_cache = false;

namespace
{
constexpr int64_t EMPTY       = 0;
constexpr int64_t SMALL       = 2 * 1024;        ///< Is stored in the head.
constexpr int64_t LARGE       = 2 * 1024 * 1024; ///< Has several fragments, and the last is not full.
constexpr int64_t FULL_BLOCKS = -1;              ///< Has several fragments, and the last is as large as the others.

constexpr bool KNOWN   = true;  ///< The cache is told the length before it gets the body.
constexpr bool UNKNOWN = false; ///< The body ends where the writer closes it.

struct LengthCase {
  char const *description;     ///< What the case exercises.
  int64_t     first_size;      ///< The body of the alternate that is stored first.
  int64_t     second_size;     ///< The body of the one that is added.
  bool        is_length_known; ///< Of the second body.
};

constexpr LengthCase CASES[] = {
  {"empty after small",                        SMALL, EMPTY,       KNOWN  },
  {"empty after large",                        LARGE, EMPTY,       KNOWN  },
  {"empty after empty",                        EMPTY, EMPTY,       KNOWN  },
  {"small after empty",                        EMPTY, SMALL,       KNOWN  },
  {"large after empty",                        EMPTY, LARGE,       KNOWN  },
  {"large after small",                        SMALL, LARGE,       KNOWN  },
  {"large of unknown length after small",      SMALL, LARGE,       UNKNOWN},
  {"small of unknown length after small",      SMALL, SMALL,       UNKNOWN},
  {"full blocks after small",                  SMALL, FULL_BLOCKS, KNOWN  },
  {"full blocks, unknown length, after small", SMALL, FULL_BLOCKS, UNKNOWN},
  {"full blocks, unknown length, after empty", EMPTY, FULL_BLOCKS, UNKNOWN},
  {"full blocks, unknown length, after large", LARGE, FULL_BLOCKS, UNKNOWN},
};

class BodyLengths : public ScriptBase
{
public:
  int
  cache_init_success_callback(int /* event ATS_UNUSED */, void * /* data ATS_UNUSED */) override
  {
    for (LengthCase const &test : CASES) {
      this->_add(test);
    }
    this->_run();
    return EVENT_DONE;
  }

private:
  void
  _add(LengthCase const &test)
  {
    std::string const url    = "http://length.example.com/" + std::to_string(&test - CASES);
    Object           &first  = _objects.emplace_back(url.c_str(), test.first_size, "text/html;charset=utf-8");
    Object           &second = _objects.emplace_back(url.c_str(), test.second_size, "image/jpeg");
    if (test.second_size == FULL_BLOCKS) {
      second.size = second.limit = 2 * int64_t{first.stripe()->shard.fragments->sizes().target};
    }
    second.is_length_known = test.is_length_known;

    for (Object *object : {&first, &second}) {
      _then([object] { return object->write(), true; });
      _then([object] { return object->is_done(); });
      _then([&test, object] {
        CAPTURE(test.description, object->size);
        CHECK(object->last_event == (object->is_length_known ? VC_EVENT_WRITE_COMPLETE : VC_EVENT_WRITE_READY));
        return true;
      });
    }
    for (Object *object : {&first, &second}) {
      _then([this, object] {
        _reader               = std::make_unique<Reader>(this->mutex.get(), *object);
        _reader->reads_to_end = true;
        _reader->start();
        return true;
      });
      _then([this] { return _reader->last_event != 0; });
      _then([&test, this, object] {
        CAPTURE(test.description, object->size);
        CHECK(_reader->last_event == VC_EVENT_EOS);
        CHECK(_reader->n_read == object->size);
        _reader.reset();
        return true;
      });
    }
  }

  std::deque<Object>      _objects;
  std::unique_ptr<Reader> _reader;
};
} // end anonymous namespace

TEST_CASE("The body of each alternate ends where its writer ended it", "[cache]")
{
  init_cache(256 * 1024 * 1024);

  this_ethread()->schedule_imm(new BodyLengths);
  this_thread()->execute();
}
