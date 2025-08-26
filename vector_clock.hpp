#ifndef VECTOR_CLOCK_HPP
#define VECTOR_CLOCK_HPP

#include "headers.hpp"

enum VectorClockType {
    BASIC,
    SK
};

class MessageBase{
    public:
    int senderId;
    int receiverId;
    int senderEventId;
    MessageBase(int sId, int rId, int sEid) : senderId(sId), receiverId(rId), senderEventId(sEid) {}
    MessageBase() = default;
};

class VectorClock {
protected:
    std::vector<int> localClock;
    int selfId;
public:
    VectorClock(int numNodes, int selfId);
    virtual void increment() = 0;
    virtual zmq::message_t generatePayload(int receiverId, int senderEventId, int &numEntries) = 0;
    virtual std::pair<int,int> parseAndMergeUpdates(const zmq::message_t& payload) = 0;
    const std::vector<int>& getClock() const { return localClock; }
};

class BasicVectorClock : public VectorClock {
protected:
    class Message : public MessageBase {
    public:
        std::vector<int> vectorClock;
        MSGPACK_DEFINE(senderId, receiverId, senderEventId, vectorClock);

        Message(int senderId, int receiverId, int senderEventId, const std::vector<int>& vectorClock)
            : MessageBase(senderId, receiverId, senderEventId), vectorClock(vectorClock) {}
        Message() = default;
    };
public:
    BasicVectorClock(int numNodes, int selfId);
    void increment() override;
    zmq::message_t generatePayload(int receiverId, int senderEventId, int &numEntries) override;
    std::pair<int, int> parseAndMergeUpdates(const zmq::message_t& payload) override;
};

class SKVectorClock : public VectorClock {
protected:
    class Message : public MessageBase {
    public:
        std::vector<std::pair<int,int>> updates;
        MSGPACK_DEFINE(senderId, receiverId, senderEventId, updates);

        Message(int senderId, int receiverId, int senderEventId, const std::vector<std::pair<int,int>>& updates)
            : MessageBase(senderId, receiverId, senderEventId), updates(updates) {}
        Message() = default;
    };
    std::vector<int> LS, LU;
public:
    SKVectorClock(int numNodes, int selfId);
    void increment() override;
    zmq::message_t generatePayload(int receiverId, int senderEventId, int &numEntries) override;
    std::pair<int, int> parseAndMergeUpdates(const zmq::message_t& payload) override;
};

#endif // VECTOR_CLOCK_HPP
