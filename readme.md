
# Channel in C++

> Channel for inter-thread communication


### Provided interface
```cpp
// Bidirectional data communication
Channel<T> ch;
```
```cpp
// Unidirectional transmitter
ChannelTransmitter tx(ch);
```
```cpp
// Unidirectional receiver
ChannelReciever cr(ch);
```


### Code example
```cpp
#include <thread>
#include <iostream>
#include <chrono>
#include <string>
#include "channel.cpp"

using namespace std;

// Declarations can be global or scoped as needed
Channel<string> DataChannel;
ChannelTransmitter tx(DataChannel);
ChannelReciever    cr(DataChannel);

void worker_thread() {
    // Mimic some work
    this_thread::sleep_for(chrono::milliseconds(200));
    // Send a message (keep it simple for the example)
    tx.send("Data sent from worker thread " + to_string(this_thread::get_id()));
}

int main() {
    vector<jthread> threads; // jthread auto-joins at scope end (C++20)
    int thread_ops = 5;
    while (thread_ops--) {
        threads.emplace_back(worker_thread);
    }

    cr.onMessage([](const string& message) {
        cout << "Message received: " << message << endl;
    });

    return 0;
}
```