#include<queue>
#include<thread>
#include<mutex>
#include<condition_variable>
#include<iostream>

using namespace std;

struct Message {
    int id;
    string payload;
    bool shutdown = false;
};

class MessageQueue {
    private:
        queue<Message> q;
        mutex m;
        condition_variable cv;
    
    public:
        void enqueue(Message& message) {
            unique_lock<mutex> lock(m);
            q.push(message);
            lock.unlock();
            cv.notify_one();
        }

        Message dequeue() {
            unique_lock<mutex> lock(m);
            cv.wait(lock, [this] { return !q.empty(); });
            Message message = q.front();
            q.pop();
            return message;
        }
};

void producer(MessageQueue& messageQueue, int numOfConsumers) {
    for (int i=0; i<10; i++) {
        Message message = {i, "This is message " + to_string(i)};
        cout<<"[PRODUCER] sending: "<<message.payload<<"\n";
        messageQueue.enqueue(message);
        this_thread::sleep_for(chrono::seconds(1));
    }

    for (int i=0; i<numOfConsumers; i++) {
        Message message = {-1, "Shutdown", true};
        messageQueue.enqueue(message);
    }
}

void consumer(MessageQueue& messageQueue, int id) {
    while(true) {
        Message message = messageQueue.dequeue();
        if (message.shutdown) {
            cout<<"    [CONSUMER "<<id<<"] shutting down"<<"\n";
            break;
        }
        cout<<"    [CONSUMER "<<id<<"] reading: "<<message.payload<<"\n";
        this_thread::sleep_for(chrono::seconds(3));
    }
}

int main() {
    MessageQueue messageQueue;
    int numOfConsumers = 2;

    thread prod(producer, ref(messageQueue), numOfConsumers);
    thread cons1(consumer, ref(messageQueue), 1);
    thread cons2(consumer, ref(messageQueue), 2);

    prod.join();
    cons1.join();
    cons2.join();
}