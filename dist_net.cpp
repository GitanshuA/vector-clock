#include "dist_net.hpp"

DistributedNetworkNode::DistributedNetworkNode(int id) : nodeId(id) {
    clock = nullptr;
    eventsDone = 0;
}

void DistributedNetworkNode::addNeighbor(int neighborNodeId) {
    neighbors.push_back(neighborNodeId);
}

void DistributedNetworkNode::sendMessage(int targetNodeIdx) {
    clock->increment();
    int eventId = ++eventsDone;
    int numEntries = 0;
    zmq::message_t payload = clock->generatePayload(neighbors[targetNodeIdx], eventId, numEntries);

    try {
        links[targetNodeIdx].send(payload, zmq::send_flags::none);
    } catch (const zmq::error_t& e) {
        // Peer not ready or transient error; drop this tick
        std::cerr << "send error: " << e.what() << "\n";
    }
    logManager.addSendEventLog(nodeId, eventId, std::chrono::steady_clock::now(), clock->getClock(), neighbors[targetNodeIdx], numEntries);
}

bool DistributedNetworkNode::tryReceiveMessage(int sourceNodeIdx) {
    zmq::message_t msg;
    if (links[sourceNodeIdx].recv(msg, zmq::recv_flags::dontwait)) {
        int eventId = ++eventsDone;
        clock->increment();
        auto resp = clock->parseAndMergeUpdates(msg);
        int senderId = resp.first;
        int senderEventId = resp.second;
        logManager.addReceiveEventLog(nodeId, eventId, std::chrono::steady_clock::now(), clock->getClock(), senderId);
        return true;
    }
    return false;
}

void DistributedNetworkNode::tryReceiveEvents(std::chrono::milliseconds timeout) {
    if(!items.empty()) {
        int rc = zmq::poll(items, timeout);
        if (rc > 0) {
            for (size_t i = 0; i < items.size(); ++i) {
                if (items[i].revents & ZMQ_POLLIN) {
                    tryReceiveMessage(i);
                }
            }
        }
    }
}

void DistributedNetworkNode::internalEvent() {
    clock->increment();
    int eventId = ++eventsDone;
    logManager.addInternalEventLog(nodeId, eventId, std::chrono::steady_clock::now(), clock->getClock());
}

void DistributedNetworkNode::sendEvent() {
    // Round Robin
    static int targetIdx = 0;
    if(targetIdx >= neighbors.size())
        targetIdx = 0;

    sendMessage(targetIdx);
    targetIdx = (targetIdx + 1) % neighbors.size();
}

void DistributedNetworkNode::reset() {
    if (clock) {
        delete clock;
    }
    clock = nullptr;
    eventsDone = 0;
    // close ZMQ sockets
    for (auto& link : links) {
        link.close();
    }
    links.clear();
    items.clear();
    logManager.reset();
}

void DistributedNetworkNode::spawnAndSimulate(VectorClockType vcType, int numNodes, double meanInterEventTime, double internalToSendRatio, int numSendEvents) {
    // Initialize vector clock
    if (vcType == BASIC) {
        clock = new BasicVectorClock(numNodes, nodeId);
    } else if (vcType == SK) {
        clock = new SKVectorClock(numNodes, nodeId);
    } else {
        throw std::invalid_argument("Unknown VectorClockType");
    }

    // Start the event loop
    worker = std::thread([this, meanInterEventTime, internalToSendRatio, numSendEvents]() {
        // Initialize ZMQ sockets
        for (int neighborId : neighbors) {
            zmq::socket_t s(DistributedNetwork::context, zmq::socket_type::pair);
            s.set(zmq::sockopt::sndhwm, 10000);
            s.set(zmq::sockopt::rcvhwm, 10000);
            s.set(zmq::sockopt::immediate, 1);
            // s.set(zmq::sockopt::tcp_keepalive, 1);

            std::string ep = DistributedNetwork::endpoint_for(nodeId, neighborId);
            if (nodeId < neighborId){
                s.bind(ep);  
            } 
            else{
                s.connect(ep); // Add retry loop
            }
            links.emplace_back(std::move(s));
        }

        // Warm-up so binds settle before first send (helps avoid initial drops)
        std::this_thread::sleep_for(std::chrono::milliseconds(100));

        // Initialize poll items
        for (size_t i = 0; i < links.size(); ++i) {
            zmq::pollitem_t item = { links[i], 0, ZMQ_POLLIN, 0 };
            items.push_back(item);
        }
        // Initialize random number generator for exponential distribution
        std::random_device rd;
        std::mt19937 gen(rd());
        std::exponential_distribution<> exp_dist(1.0 / meanInterEventTime);

        auto next_period = [&]() {
            return std::chrono::microseconds(static_cast<int>(1e3*exp_dist(gen)));
        };

        auto period = next_period();
        auto next_send = Clock::now() + period;
        int to_send = numSendEvents;
        bool done_sending = (to_send == 0);
        auto done_time = Clock::now();
        auto grace_after_done = 5 * std::chrono::microseconds(static_cast<int>(meanInterEventTime*1e3));
        
        while (!g_stop) {
            int timeout_us = 1000;
            if (!done_sending) {
                auto now = Clock::now();
                if (next_send > now) {
                    timeout_us = (int)std::clamp(
                        (long long)std::chrono::duration_cast<std::chrono::microseconds>(next_send - now).count(),
                        0LL, 1000000LL);
                } else {
                    timeout_us = 0;
                }
            }

            tryReceiveEvents(std::chrono::milliseconds(timeout_us / 1000));

            auto now = Clock::now();
            if (!done_sending && now >= next_send) {
                // Choose event type based on internalToSendRatio
                std::uniform_real_distribution<> dist(0.0, 1.0);
                if (dist(gen) < internalToSendRatio / (1 + internalToSendRatio)) {
                    internalEvent();
                } else {
                    sendEvent();
                    to_send--;
                    if (to_send == 0) {
                        done_sending = true;
                        done_time = now;
                    }
                }
                period = next_period();
                next_send += period;
            }

            // Check for grace period after sending
            if (done_sending && now - done_time > 10 * grace_after_done) break;
        }
    });
}

DistributedNetwork::DistributedNetwork(int numNodes) : numNodes(numNodes) {
    for (int i = 0; i < numNodes; ++i) {
        nodes.emplace_back(i);
    }
}

DistributedNetwork::DistributedNetwork(int numNodes, std::vector<std::vector<int>> &adj) : numNodes(numNodes) {
    for (int i = 0; i < numNodes; ++i) {
        nodes.emplace_back(i);
    }
    for (int i = 0; i < adj.size(); ++i) {
        for (int j = 0; j < adj[i].size(); ++j) {
            addConnection(i, adj[i][j]);
        }
    }
}

void DistributedNetwork::addNode() {
    nodes.emplace_back(numNodes);
    numNodes++;
}

void DistributedNetwork::addConnection(int nodeId1, int nodeId2) {
    if (nodeId1 < nodes.size() && nodeId2 < nodes.size()) {
        nodes[nodeId1].addNeighbor(nodeId2);
    }
}

std::string DistributedNetwork::endpoint_for(int a, int b) {
    int u = std::min(a,b), v = std::max(a,b);
    return std::string("inproc://edge-") + std::to_string(u) + "-" + std::to_string(v);
}

void DistributedNetwork::resetNetwork() {
    for (auto& node : nodes) {
        node.reset();
    }
    // wait for endpoints to be freed
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
}

void DistributedNetwork::simulate(VectorClockType vcType, double meanInterEventTime, double internalToSendRatio, int numSendEvents) {
    resetNetwork();
    for (auto& node : nodes) {
        node.spawnAndSimulate(vcType, nodes.size(), meanInterEventTime, internalToSendRatio, numSendEvents);
    }
    for (auto& node : nodes) {
        node.worker.join();
    }
    this->vcType = vcType;
}

void DistributedNetwork::generateSimReport(const std::string& filename) {
    std::fstream fs(filename, std::fstream::out);
    if (!fs) {
        std::cerr << "Error opening file for writing: " << filename << std::endl;
        return;
    }

    int totalEntriesSent = 0, totalSendEvents = 0;

    // sort all logs from all nodes by timestamp
    std::vector<EventLog*> allLogs;
    std::cout << "Stats for ";
    if (vcType == VectorClockType::SK) {
        std::cout << "SK Vector Clocks: " << std::endl << std::endl;
    } else {
        std::cout << "Basic Vector Clocks: " << std::endl << std::endl;
    }
    // Space utilized by each thread for storing vector clocks
    std::cout << "Space utilized by each thread for storing vector clocks: ";
    if (vcType == VectorClockType::SK) {
        std::cout << 3 * numNodes * sizeof(int) << " bytes" << std::endl;
    } else {
        std::cout << numNodes * sizeof(int) << " bytes" << std::endl;
    }
    std::cout << std::endl;

    std::cout << "Avg. Size of message for each process: " << std::endl;
    for (const auto& node : nodes) {
        auto logs = node.logManager.getLogs();
        allLogs.insert(allLogs.end(), logs.begin(), logs.end());
        totalEntriesSent += node.logManager.getTotalEntriesSent();
        totalSendEvents += node.logManager.getNumSendEvents();

        // Avg. size of message for each process
        std::cout << "Process " << (node.nodeId + 1) << ": ";
        if(vcType == VectorClockType::SK)
            std::cout << (node.logManager.getNumSendEvents() == 0 ? 0 : (node.logManager.getTotalEntriesSent() / node.logManager.getNumSendEvents())) * 2 * sizeof(int)
            << " bytes" << std::endl;
        else
            std::cout << (node.logManager.getNumSendEvents() == 0 ? 0 : (node.logManager.getTotalEntriesSent() / node.logManager.getNumSendEvents())) * sizeof(int)
            << " bytes" << std::endl;
    }
    std::cout << std::endl;
    std::sort(allLogs.begin(), allLogs.end(), [](const EventLog* a, const EventLog* b) {
        return a->eventTime < b->eventTime;
    });

    for (const auto& log : allLogs) {
        log->printLog(fs);
    }

    fs.close();

    std::cout << "Average entries per message: " << (totalEntriesSent / (double)totalSendEvents) << std::endl;
    std::cout << std::endl << "==============================" << std::endl;
}
