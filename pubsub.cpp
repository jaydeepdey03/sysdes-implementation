#include <iostream>
#include <vector>
#include <functional>

using namespace std;

struct Message
{
    string topic;
    long long timestamp;
    string payload;

    Message(const string &t, const string &p) : topic(t), payload(p), timestamp(chrono::system_clock::now().time_since_epoch().count()) {}
};

class Subscribers
{
public:
    string id;
    function<void(const Message &)> callback;

    Subscribers(const string &id, function<void(const Message &)> cb) : id(id), callback(cb) {};
};

class Queue
{
    unordered_map<string, vector<Subscribers>> subscribers;
    unordered_map<string, vector<Message>> msghistory;

    Queue(const unordered_map<string, vector<Subscribers>> &s, unordered_map<string, vector<Message>> &h) : subscribers(s), msghistory(h) {};

public:
    bool subscribe(const string &topic, const Subscribers &user)
    {
        auto &subs = subscribers[topic];
        for (const Subscribers &sub : subs)
        {
            if (sub.id == user.id)
            {
                cout << "[WARN]: Subscriber has already subscribed to the topic" << endl;
                return false;
            }
        }

        subs.push_back(user);
        cout << "[SUCCESS]: Succesfully subscribed to the topic: " << topic << endl;
        return true;
    }

    void publish(const string &topic, const string &msg)
    {
        Message message = Message(topic, msg);
        msghistory[topic].push_back(message);

        auto it = subscribers.find(topic);
        if (it == subscribers.end() || it->second.empty())
        {
            cout << "[PUB]: No subscribers present" << endl;
            return;
        }

        cout << "[PUB]: " << subscribers.size() << " subscribers for the topic " << topic << endl;

        auto &subs = subscribers[topic];

        for (auto &allsubs : subs)
        {
            try
            {
                allsubs.callback(message);
            }
            catch (const exception &e)
            {
                cout << "[PUB]: Subscriber's callback threw error" << endl;
                cerr << e.what() << '\n';
            }
        }
    }
};

int main()
{

    return 0;
}