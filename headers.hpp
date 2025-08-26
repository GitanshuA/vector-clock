#ifndef HEADERS_HPP
#define HEADERS_HPP

#include <iostream>
#include <fstream>
#include <vector>
#include <zmq.hpp>
#include <msgpack.hpp>
#include <thread>
#include <random>
#include <csignal>
#include <chrono>
#include <algorithm>
#include <string>
#include <sstream>

using Clock = std::chrono::steady_clock;
static volatile std::sig_atomic_t g_stop = 0;

#endif // HEADERS_HPP