#pragma once

#include <cstddef>
#include <cstdint>
#include <cerrno>
#include <cstdlib>
#include <limits>
#include <random>
#include <stdexcept>

#include "framework/message_passing/node_context.h"

namespace assignment1 {

// Message types

// You may extend or replace these definitions.
enum class MessageType {
  PRIORITY,
  JOINED_MIS
};

struct Message {
  MessageType type = MessageType::PRIORITY;

  std::uint64_t priority = 0;
};

// Local Vertex State

// You may extend or replace these definitions.
enum class Status {
  ACTIVE,
  IN_MIS,
  NOT_IN_MIS
};

struct State {
  Status status = Status::ACTIVE;
  std::mt19937_64 random_generator{0};
  bool random_generator_initialized = false;

  std::uint64_t last_priority = 0;
  bool has_last_priority = false;

  // TODO (students):
  // Add any local variables needed by your MIS algorithm here.
};

// Communication counting
// Returns the number of bits in the message.
// The function implementation in algorithm.cpp.
size_t message_bits(const Message& message, size_t n);

inline std::uint64_t configured_seed() {
  const char* value = std::getenv("MIS_SEED");
  if (value == nullptr) {
    return 0;
  }
  if (value[0] == '\0' || value[0] == '-') {
    throw std::invalid_argument("MIS_SEED must be an unsigned integer");
  }

  errno = 0;
  char* end = nullptr;
  const auto parsed = std::strtoull(value, &end, 10);
  if (errno == ERANGE || end == value || *end != '\0' ||
      parsed > std::numeric_limits<std::uint64_t>::max()) {
    throw std::invalid_argument("MIS_SEED must be an unsigned integer");
  }
  return static_cast<std::uint64_t>(parsed);
}

// Called once per active vertex in every synchronous round.
// You have to implement the randomized MIS algorithm here.
// Available operations include:
//
//   ctx.id()
//   ctx.num_nodes()
//   ctx.state()
//   ctx.messages()
//   ctx.send(neighbor, message)
//   ctx.broadcast(message)
//   ctx.for_each_neighbor(callback)
//   ctx.terminate()
//

template <class Context>
void algorithm(Context& ctx) {
  // TODO (students):
  // Implement randomized MIS using synchronous rounds.
  auto& state = ctx.state();

  for (const auto& envelope : ctx.messages()) {
    if (envelope.payload.type == MessageType::JOINED_MIS) {
      state.status = Status::NOT_IN_MIS;
      ctx.terminate();
      return;
    }
  }

  std::size_t degree = 0;
  ctx.for_each_neighbor([&](auto) { ++degree; });
  if (degree == 0) {
    state.status = Status::IN_MIS;
    ctx.terminate();
    return;
  }

  if (!state.random_generator_initialized) {
    const std::uint64_t seed = configured_seed();
    const std::uint64_t id = static_cast<std::uint64_t>(ctx.id());
    std::seed_seq sequence{
        static_cast<std::uint32_t>(seed),
        static_cast<std::uint32_t>(seed >> 32),
        static_cast<std::uint32_t>(id),
        static_cast<std::uint32_t>(id >> 32)};
    state.random_generator.seed(sequence);
    state.random_generator_initialized = true;
  }

  bool check = state.has_last_priority;
  for (const auto& envelope : ctx.messages()) {
    const auto& message = envelope.payload;
    if (message.type == MessageType::PRIORITY &&
        (message.priority < state.last_priority ||
         (message.priority == state.last_priority &&
          envelope.sender < ctx.id()))) {
      check = false;
      break;
    }
  }

  if (check) {
    state.status = Status::IN_MIS;
    ctx.broadcast(Message{MessageType::JOINED_MIS});
    ctx.terminate();
    return;
  }

  const auto r = state.random_generator();

  state.last_priority = r;
  state.has_last_priority = true;

  ctx.broadcast(Message{MessageType::PRIORITY, r});
  (void)ctx;
}

}  // namespace assignment1
