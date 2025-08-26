#ifndef DIST_NET_HPP
#define DIST_NET_HPP

#include "headers.hpp"
#include "vector_clock.hpp"

class EventLog {
    protected:
    int processId;
    int eventId;
    std::chrono::steady_clock::time_point eventTime;
    std::vector<int> vectorClockState;
    friend class LogManager;
    friend class DistributedNetwork;
    virtual void printLog() const = 0;
    virtual void printLog(std::fstream& fs) const = 0;
    EventLog(int pid, int eid, const std::chrono::steady_clock::time_point& time, const std::vector<int>& vcState)
        : processId(pid + 1), eventId(eid), eventTime(time), vectorClockState(vcState) {}
};

class InternalEventLog : public EventLog {
    friend class LogManager;
    friend class DistributedNetwork;
    void printLog() const {
        std::cout << "Process" << processId << " executes internal event e" << processId << eventId << " at " 
                  << std::chrono::duration_cast<std::chrono::milliseconds>(eventTime.time_since_epoch()).count() << ", vc: [";
        for (const auto& vc : vectorClockState) {
            std::cout << vc;
            if (&vc != &vectorClockState.back()) {
                std::cout << " ";
            }
        }
        std::cout << "]" << std::endl;
    }
    void printLog(std::fstream& fs) const {
        fs << "Process" << processId << " executes internal event e" << processId << eventId << " at "
           << std::chrono::duration_cast<std::chrono::milliseconds>(eventTime.time_since_epoch()).count() << ", vc: [";
        for (const auto& vc : vectorClockState) {
            fs << vc;
            if (&vc != &vectorClockState.back()) {
                fs << " ";
            }
        }
        fs << "]" << std::endl;
    }

    InternalEventLog(int nodeId, int eventId, const std::chrono::steady_clock::time_point& time, const std::vector<int>& vcState)
        : EventLog(nodeId, eventId, time, vcState) {}
};

class SendEventLog : public EventLog {
    friend class LogManager;
    friend class DistributedNetwork;
    int receiverId;

    void printLog() const{
        std::cout << "Process" << processId << " sends message m" << processId << eventId << " to process" << receiverId << " at "
                  << std::chrono::duration_cast<std::chrono::milliseconds>(eventTime.time_since_epoch()).count() << ", vc: [";
        for (const auto& vc : vectorClockState) {
            std::cout << vc;
            if (&vc != &vectorClockState.back()) {
                std::cout << " ";
            }
        }
        std::cout << "]" << std::endl;
    }
    void printLog(std::fstream& fs) const {
        fs << "Process" << processId << " sends message m" << processId << eventId << " to process" << receiverId << " at "
           << std::chrono::duration_cast<std::chrono::milliseconds>(eventTime.time_since_epoch()).count() << ", vc: [";
        for (const auto& vc : vectorClockState) {
            fs << vc;
            if (&vc != &vectorClockState.back()) {
                fs << " ";
            }
        }
        fs << "]" << std::endl;
    }
    SendEventLog(int pid, int eid, const std::chrono::steady_clock::time_point& time, const std::vector<int>& vcState, int receiverId)
        : EventLog(pid, eid, time, vcState), receiverId(receiverId + 1) {}

};

class ReceiveEventLog : public EventLog {
    friend class LogManager;
    int senderId;

    void printLog() const{
        std::cout << "Process" << processId << " receives message m" << senderId << eventId << " from process" << senderId << " at "
                  << std::chrono::duration_cast<std::chrono::milliseconds>(eventTime.time_since_epoch()).count() << ", vc: [";
        for (const auto& vc : vectorClockState) {
            std::cout << vc;
            if (&vc != &vectorClockState.back()) {
                std::cout << " ";
            }
        }
        std::cout << "]" << std::endl;
    }
    void printLog(std::fstream& fs) const {
        fs << "Process" << processId << " receives message m" << senderId << eventId << " from process" << senderId << " at "
           << std::chrono::duration_cast<std::chrono::milliseconds>(eventTime.time_since_epoch()).count() << ", vc: [";
        for (const auto& vc : vectorClockState) {
            fs << vc;
            if (&vc != &vectorClockState.back()) {
                fs << " ";
            }
        }
        fs << "]" << std::endl;
    }

    ReceiveEventLog(int pid, int eid, const std::chrono::steady_clock::time_point& time, const std::vector<int>& vcState, int senderId)
        : EventLog(pid, eid, time, vcState), senderId(senderId + 1) {}
};

class LogManager {
    std::vector<EventLog*> eventLogs;
    int numSendEvents;
    int totalEntriesSent;
public:
    void addInternalEventLog(int nodeId, int eventId, const std::chrono::steady_clock::time_point& time, const std::vector<int>& vcState) {
        eventLogs.push_back(new InternalEventLog(nodeId, eventId, time, vcState));
    }
    void addSendEventLog(int nodeId, int eventId, const std::chrono::steady_clock::time_point& time, const std::vector<int>& vcState, int receiverId, int numEntries) {
        eventLogs.push_back(new SendEventLog(nodeId, eventId, time, vcState, receiverId));
        numSendEvents++;
        totalEntriesSent += numEntries;
    }
    void addReceiveEventLog(int nodeId, int eventId, const std::chrono::steady_clock::time_point& time, const std::vector<int>& vcState, int senderId) {
        eventLogs.push_back(new ReceiveEventLog(nodeId, eventId, time, vcState, senderId));
    }
    void reset() {
        for (auto log : eventLogs) {
            delete log;
        }
        eventLogs.clear();
        numSendEvents = 0;
        totalEntriesSent = 0;
    }
    std::vector<EventLog*> getLogs() const {
        return eventLogs;
    }
    int getNumSendEvents() const { return numSendEvents; }
    int getTotalEntriesSent() const { return totalEntriesSent; }
    LogManager() : numSendEvents(0), totalEntriesSent(0) {}
    ~LogManager() {
        reset();
    }
};

class DistributedNetworkNode {
    friend class DistributedNetwork;
    VectorClock* clock;
    int nodeId;
    int eventsDone;
    std::thread worker;
    std::vector<int> neighbors;
    std::vector<zmq::socket_t> links; // initialisation left (on thread)
    std::vector<zmq::pollitem_t> items; // initialisation left (on thread)
    LogManager logManager;
    void sendMessage(int targetNodeIdx);
    bool tryReceiveMessage(int sourceNodeIdx);
    void addNeighbor(int neighborNodeId);
    void sendEvent();
    void internalEvent();
    void reset();
    void tryReceiveEvents(std::chrono::milliseconds timeout);
public:
    void spawnAndSimulate(VectorClockType vcType, int numNodes, double meanInterEventTime, double internalToSendRatio, int numSendEvents);
    DistributedNetworkNode(int id);

    DistributedNetworkNode(const DistributedNetworkNode&) = delete;            // no copy
    DistributedNetworkNode& operator=(const DistributedNetworkNode&) = delete;

    DistributedNetworkNode(DistributedNetworkNode&&) noexcept = default;       // yes move
    DistributedNetworkNode& operator=(DistributedNetworkNode&&) noexcept = default;
};

class DistributedNetwork {
    friend class DistributedNetworkNode;
    std::vector<DistributedNetworkNode> nodes;
    static inline zmq::context_t context = zmq::context_t(1);
    int numNodes;
    VectorClockType vcType;
public:
    void addNode();
    void addConnection(int nodeId1, int nodeId2);
    static std::string endpoint_for(int a, int b);
    void simulate(VectorClockType vcType, double meanInterEventTime, double internalToSendRatio, int numSendEvents);
    void generateSimReport(const std::string& filename);
    void resetNetwork();
    DistributedNetwork(int numNodes);
    DistributedNetwork(int numNodes, std::vector<std::vector<int>> &adj);
};


#endif // DIST_NET_HPP
