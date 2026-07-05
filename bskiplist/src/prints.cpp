// Copyright 2025 Yicong Luo and contributors

// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at

//     http://www.apache.org/licenses/LICENSE-2.0

// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <cstdint>

#include "../include/BSkipList.hpp"

template <typename traits>
void BSkip<traits>::print_leaves()
{
    auto n = headers[0];
    while (n)
    {
        n->print_keys();
        n = n->next;
    }
}

template <typename traits>
void BSkip<traits>::print_all()
{
    for (int i = MAX_HEIGHT - 1; i >= 0; i--)
    {
        printf("LEVEL %d\n", i);
        auto n = headers[i];
        while (n)
        {
            n->print_keys();
            n = n->next;
        }
    }
}

// count the number of elements in the skiplist
template <typename traits>
void BSkip<traits>::count_all() {
    uint64_t total_nodes = 0;
    uint64_t total_keys = 0;
    uint64_t total_size = 0;
    ReaderWriterLock lock;
    ReaderWriterLock2 lock2;
    // print number of keys on every level
    for (int i = MAX_HEIGHT - 1; i >= 0; i--) {
        uint64_t level_total = 0;
        auto n = headers[i];
        while (n) {
            total_nodes++;
            total_keys += n->num_elts;
            level_total += n->num_elts;
            if (i == 0) {
                BSkipNodeLeaf<traits> *node = (BSkipNodeLeaf<traits> *)n;
                total_size += sizeof(*node);
                total_size += sizeof(lock2);
                // printf("mutex size: %lu\n", sizeof(lock2));
            } else {
                BSkipNodeInternal<traits> *node = (BSkipNodeInternal<traits> *)n;
                total_size += sizeof(*node);
                // printf("node size: %lu\n", sizeof(*node));
                // measure lock here since it's not part of sizeof
                total_size += lock.size();
            }
            n = n->next;
        }
        // subtract 2 for sentinels
        printf("total elements in level %d: %lu\n", i, level_total - 2);
    }

    printf("total size: %lu\n", total_size);
    printf("total nodes: %lu\n", total_nodes);
    printf("total keys: %lu\n", total_keys);

    printf("fill ratio: %f\n", (double) total_keys / total_nodes);
    printf("bytes per node: %f\n", (double) total_size / total_nodes);
}

#include "instances.cpp"