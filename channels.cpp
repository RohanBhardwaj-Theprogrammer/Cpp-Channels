#include <condition_variable>
#include <queue>
#include <mutex>
#include <utility> 


template <typename T>
class Channel {
private:
    std::queue<T> msg_queue;
    std::mutex mtx;
    bool closed = false;
    std::condition_variable cv;

public:
    Channel() = default;
    Channel(const Channel&) = delete;
    Channel& operator=(const Channel&) = delete;

    // send by copy
    bool transmit(const T& msg) {
        std::unique_lock<std::mutex> lock(mtx);
        if (closed) return false;
        msg_queue.push(msg);
        lock.unlock();
        cv.notify_one();
        return true;
    }

    // send by move
    bool transmit(T&& msg) {
        std::unique_lock<std::mutex> lock(mtx);
        if (closed) return false;
        msg_queue.push(std::move(msg));
        lock.unlock();
        cv.notify_one();
        return true;
    }

    // Blocking receive:
    bool receive(T& out) {
        std::unique_lock<std::mutex> lock(mtx);
        cv.wait(lock, [this] { return !msg_queue.empty() || closed; });

        if (msg_queue.empty()) {
            // closed && empty
            return false;
        }

        out = std::move(msg_queue.front());
        msg_queue.pop();
        return true;
    }

    // Non-blocking try_receive:
    // Returns true and fills 'out' when message available, otherwise false.
    bool try_receive(T& out) {
        std::unique_lock<std::mutex> lock(mtx);
        if (msg_queue.empty()) return false;
        out = std::move(msg_queue.front());
        msg_queue.pop();
        return true;
    }

    void close() {
        std::unique_lock<std::mutex> lock(mtx);
        closed = true;
        lock.unlock();
        cv.notify_all();
    }

    bool is_closed() const {
        std::unique_lock<std::mutex> lock(mtx);
        return closed;
    }

    virtual ~Channel() = default;
};

template <typename T>
class ChannelReciever {
    Channel<T>* channel=nullptr;
public:
    ChannelReciever(Channel<T>* channel_) : channel(channel_) {}

    virtual void onMessage(void (*func)(const T&)) {
        if(!channel || channel.is_closed()) {
            return ;
        }
        T msg;
        while (channel.receive(msg)) {
            func(msg);
        }
    }
};

template <typename T>
class ChannelTransmitter {
    Channel<T>* channel= nullptr;

public:
    ChannelTransmitter(Channel<T>*channel_) : channel(channel_) {}

    bool send(const T& message) {
        if(!channel || channel.is_closed()) {
            return false;
        }
        return channel.transmit(message);
    }

    bool send(T&& message) {
        if(!channel || channel.is_closed()) {
            return false;
        }
        return channel.transmit(std::move(message));
    }

    ~ChannelTransmitter() {
        channel.close();
    }
};

