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
    // TOPIC -> subscribers
    unordered_map<string, vector<Subscribers>> subscribers;
    // TOPIC -> Messages
    unordered_map<string, vector<Message>> msghistory;

public:
    bool subscribe(const string &topic, const Subscribers &user)
    {
        auto &subs = subscribers[topic];
        for (const Subscribers &sub : subs)
        {
            if (sub.id == user.id)
            {
                cout << "[SUB]: Subscriber has already subscribed to the topic" << endl;
                return false;
            }
        }

        subs.push_back(user);
        cout << "[SUB]: Succesfully subscribed to the topic: " << topic << endl;
        return true;
    }

    void publish(const string &topic, const string &msg)
    {
        Message message = Message(topic, msg);
        msghistory[topic].push_back(message);

        auto it = subscribers.find(topic);
        // either topic is not present or topic has no subscribers;
        if (it == subscribers.end() || it->second.empty())
        {
            cout << "[PUB]: Topic is not present or No subscribers present for topic " << topic << endl;
            return;
        }

        cout << "[PUB]: " << it->second.size() << " subscribers for the topic " << topic << endl;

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

    bool unsubscribe(const string &topic, const string &userId)
    {

        auto it = subscribers.find(topic);

        if (it == subscribers.end())
        {
            cout << "[UNSUB]: Topic doesn't exist" << endl;
            return false;
        }

        auto &subs = it->second;

        for (auto s = subs.begin(); s != subs.end(); s++)
        {
            if (s->id == userId)
            {
                subs.erase(s);
                cout << "[UNSUB]: Unsubscibed from " << topic << " for subscriber id" << s->id << endl;
                return true;
            }
        }

        return false;
    }

    void replay(const string &topic, const Subscribers &user)
    {
        auto it = msghistory.find(topic);

        if (it == msghistory.end() || it->second.empty())
        {
            cout << "[REPLAY] No history for topic '" << topic << "'\n";
            return;
        }

        cout << "[REPLAY] Sending " << it->second.size()
             << " historical message(s) to '" << user.id << "'\n";

        for (const auto &msg : it->second)
        {
            user.callback(msg);
        }
    }
};

int main()
{
    Queue broker;

    // subscribers

    Subscribers notif_subs("notification-service", [](const Message &msg)
                           { cout << "Topic: " << msg.topic << " Payload: " << msg.payload << " on: " << msg.timestamp << endl; });

    Subscribers analytics_subs("analytics-service", [](const Message &msg)
                               { cout << "Topic: " << msg.topic << " Payload: " << msg.payload << endl; });

    broker.subscribe("notif", notif_subs);
    broker.subscribe("analytics", analytics_subs);

    broker.publish("notif", "Hi this is the first notification");
    broker.publish("analytics", "Hi this is the first analytics");

    return 0;
}