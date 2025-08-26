#include "vector_clock.hpp"

// Base VectorClock constructor
VectorClock::VectorClock(int numNodes, int selfId) : localClock(numNodes, 0), selfId(selfId) {}

// BasicVectorClock

BasicVectorClock::BasicVectorClock(int numNodes, int selfId) : VectorClock(numNodes, selfId) {}

void BasicVectorClock::increment() {
    localClock[selfId]++;
}

zmq::message_t BasicVectorClock::generatePayload(int receiverId, int senderEventId, int &numEntries) {
    Message msg(selfId, receiverId, senderEventId, localClock);
    msgpack::sbuffer buffer;
    msgpack::pack(buffer, msg);
    numEntries = localClock.size();
    return zmq::message_t(buffer.data(), buffer.size());
}

std::pair<int, int> BasicVectorClock::parseAndMergeUpdates(const zmq::message_t& payload) {
    const char* data = static_cast<const char*>(payload.data());
    std::size_t size = payload.size();
    msgpack::object_handle oh = msgpack::unpack(data, size);
    Message msg;
    oh.get().convert(msg);
    for(int i = 0; i < localClock.size(); i++){
        localClock[i] = std::max(localClock[i], msg.vectorClock[i]);
    }

    return {msg.senderId, msg.senderEventId};
}


// SKVectorClock

SKVectorClock::SKVectorClock(int numNodes, int selfId) : VectorClock(numNodes, selfId), LS(numNodes, 0), LU(numNodes, 0) {}

void SKVectorClock::increment() {
    localClock[selfId]++;
    LS[selfId] = localClock[selfId];
    LU[selfId] = localClock[selfId];
}

zmq::message_t SKVectorClock::generatePayload(int receiverId, int senderEventId, int &numEntries) {
    std::vector<std::pair<int, int>> updates;
    for (size_t i = 0; i < localClock.size(); ++i) {
        if (LU[i] > LS[receiverId]) {
            updates.emplace_back(i, localClock[i]);
        }
    }
    LS[receiverId] = localClock[selfId];
    Message msg(selfId, receiverId, senderEventId, updates);
    msgpack::sbuffer buffer;
    msgpack::pack(buffer, msg);
    numEntries = updates.size();
    return zmq::message_t(buffer.data(), buffer.size());
}

std::pair<int, int> SKVectorClock::parseAndMergeUpdates(const zmq::message_t& payload) {
    const char* data = static_cast<const char*>(payload.data());
    std::size_t size = payload.size();
    msgpack::object_handle oh = msgpack::unpack(data, size);
    Message msg;
    oh.get().convert(msg);

    for (const auto& [nodeId, timestamp] : msg.updates) {
        if (nodeId < localClock.size()) {
            localClock[nodeId] = std::max(localClock[nodeId], timestamp);
            LU[nodeId] = localClock[selfId];
        }
    }

    return {msg.senderId, msg.senderEventId};
}

