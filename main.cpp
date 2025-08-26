#include "headers.hpp"
#include "dist_net.hpp"

void handle_sigint(int){ g_stop = 1; }   // set when you press Ctrl+C

int main(){
    std::signal(SIGINT, handle_sigint);
    int n, m;
    double lambda, alpha;

    std::ifstream ifs("inp-params.txt");
    if (!ifs) {
        std::cerr << "Error opening input file." << std::endl;
        return 1;
    }
    ifs >> n >> lambda >> alpha >> m;

    // read adjacency list line by line
    std::vector<std::vector<int>> adj(n);
    
    std::string line;
    while (std::getline(ifs, line)) {
        if (line.empty()) continue;

        std::stringstream ss(line);
        int source_node;
        int neighbor_node;

        ss >> source_node;

        if (source_node > 0 && source_node <= n) {
            while (ss >> neighbor_node) {
                adj[source_node - 1].push_back(neighbor_node - 1);
            }
        } else {
            std::cerr << "Warning: Node " << source_node << " is out of range [1, " << n << "]. Ignoring line." << std::endl;
        }
    }

    DistributedNetwork network(n, adj);

    network.simulate(VectorClockType::BASIC, lambda, alpha, m);
    network.generateSimReport("simulation_report_basic.txt");

    network.simulate(VectorClockType::SK, lambda, alpha, m);
    network.generateSimReport("simulation_report_sk.txt");
}