#include <cassert>
#include <atomic>
#include <chrono>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#include "channels.cpp"

using namespace std;

static void test_single_producer_single_consumer() {
    Channel<int> ch;
    atomic<int> received{0};

    jthread consumer([&] {
        int v;
        while (ch.receive(v)) {
            ++received;
        }
    });

    jthread producer([&] {
        for (int i = 0; i < 100; ++i) {
            bool ok = ch.transmit(i);
            assert(ok);
            this_thread::sleep_for(chrono::milliseconds(1));
        }
    });

    producer.join();
    ch.close();
    consumer.join();

    assert(received == 100);
    int dummy = -1;
    // After close and drain, try_receive should report no data
    bool any = ch.try_receive(dummy);
    assert(!any);

    cout << "test_single_producer_single_consumer: OK (received=" << received.load() << ")\n";
}

static void test_multi_producer_single_consumer() {
    Channel<int> ch;
    const int producers = 4;
    const int msgs_per_producer = 250; // total 1000
    const int expected = producers * msgs_per_producer;

    atomic<int> received{0};

    jthread consumer([&] {
        int v;
        while (ch.receive(v)) {
            ++received;
        }
    });

    vector<jthread> prod;
    prod.reserve(producers);
    for (int p = 0; p < producers; ++p) {
        prod.emplace_back([&, p] {
            for (int i = 0; i < msgs_per_producer; ++i) {
                bool ok = ch.transmit((p << 20) | i);
                assert(ok);
            }
        });
    }

    for (auto &t : prod) t.join();
    ch.close();
    consumer.join();

    assert(received == expected);
    cout << "test_multi_producer_single_consumer: OK (received=" << received.load() << ")\n";
}

static void test_string_move_send() {
    Channel<string> ch;
    atomic<int> received{0};

    jthread consumer([&] {
        string s;
        while (ch.receive(s)) {
            // basic sanity: messages are non-empty
            assert(!s.empty());
            ++received;
        }
    });

    jthread producer([&] {
        for (int i = 0; i < 50; ++i) {
            string msg = string("msg-") + to_string(i);
            bool ok = ch.transmit(std::move(msg));
            assert(ok);
        }
    });

    producer.join();
    ch.close();
    consumer.join();

    assert(received == 50);
    cout << "test_string_move_send: OK (received=" << received.load() << ")\n";
}

int main() {
    test_single_producer_single_consumer();
    test_multi_producer_single_consumer();
    test_string_move_send();
    cout << "All Channel tests passed.\n";
    return 0;
}
