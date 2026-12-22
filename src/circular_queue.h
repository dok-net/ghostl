/*
circular_queue.h - Lightweight lock-free single-producer/single-consumer circular queue
Copyright (c) 2019 Dirk O. Kaar. All rights reserved.

This library is free software; you can redistribute it and/or
modify it under the terms of the GNU Lesser General Public
License as published by the Free Software Foundation; either
version 2.1 of the License, or (at your option) any later version.

This library is distributed in the hope that it will be useful,
but WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
Lesser General Public License for more details.

You should have received a copy of the GNU Lesser General Public
License along with this library; if not, write to the Free Software
Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA  02110-1301  USA
*/

#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <type_traits>
#include <utility>

#if defined(ARDUINO_ARCH_ESP32)
#include <esp_attr.h>
#else
#ifndef IRAM_ATTR
#define IRAM_ATTR
#endif
#endif

namespace ghostl {

template<typename T, typename ForEachArg = void>
class circular_queue {
public:
    circular_queue() = default;
    explicit circular_queue(size_t capacity)
        : m_capacity(capacity + 1)
        , m_buffer(capacity > 0 ? std::make_unique<T[]>(capacity + 1) : nullptr) {}

    circular_queue(circular_queue&& other) noexcept
        : m_capacity(other.m_capacity)
        , m_inPos(other.m_inPos.load(std::memory_order_relaxed))
        , m_outPos(other.m_outPos.load(std::memory_order_relaxed))
        , m_buffer(std::move(other.m_buffer)) {
        other.m_capacity = 0;
        other.m_inPos.store(0, std::memory_order_relaxed);
        other.m_outPos.store(0, std::memory_order_relaxed);
    }

    circular_queue& operator=(circular_queue&& other) noexcept {
        if (this != &other) {
            m_capacity = other.m_capacity;
            m_inPos.store(other.m_inPos.load(std::memory_order_relaxed), std::memory_order_relaxed);
            m_outPos.store(other.m_outPos.load(std::memory_order_relaxed), std::memory_order_relaxed);
            m_buffer = std::move(other.m_buffer);
            other.m_capacity = 0;
            other.m_inPos.store(0, std::memory_order_relaxed);
            other.m_outPos.store(0, std::memory_order_relaxed);
        }
        return *this;
    }

    circular_queue(const circular_queue&) = delete;
    circular_queue& operator=(const circular_queue&) = delete;

    size_t capacity() const noexcept {
        return m_capacity > 0 ? m_capacity - 1 : 0;
    }

    void flush() noexcept {
        m_outPos.store(m_inPos.load(std::memory_order_acquire), std::memory_order_release);
    }

    size_t available() const noexcept {
        if (m_capacity == 0) { return 0; }
        const size_t inPos = m_inPos.load(std::memory_order_acquire);
        const size_t outPos = m_outPos.load(std::memory_order_relaxed);
        return (inPos >= outPos) ? (inPos - outPos) : (m_capacity - outPos + inPos);
    }

    size_t available_for_push() const noexcept {
        if (m_capacity == 0) { return 0; }
        return capacity() - available();
    }

    bool IRAM_ATTR push() noexcept {
        if (m_capacity == 0) { return false; }
        const size_t inPos = m_inPos.load(std::memory_order_relaxed);
        const size_t nextPos = (inPos + 1 == m_capacity) ? 0 : inPos + 1;
        if (nextPos == m_outPos.load(std::memory_order_acquire)) {
            return false;
        }
        m_inPos.store(nextPos, std::memory_order_release);
        return true;
    }

    bool IRAM_ATTR push(T&& val) noexcept {
        if (m_capacity == 0) { return false; }
        const size_t inPos = m_inPos.load(std::memory_order_relaxed);
        const size_t nextPos = (inPos + 1 == m_capacity) ? 0 : inPos + 1;
        if (nextPos == m_outPos.load(std::memory_order_acquire)) {
            return false;
        }
        m_buffer[inPos] = std::move(val);
        m_inPos.store(nextPos, std::memory_order_release);
        return true;
    }

    bool IRAM_ATTR push(const T& val) noexcept {
        if (m_capacity == 0) { return false; }
        const size_t inPos = m_inPos.load(std::memory_order_relaxed);
        const size_t nextPos = (inPos + 1 == m_capacity) ? 0 : inPos + 1;
        if (nextPos == m_outPos.load(std::memory_order_acquire)) {
            return false;
        }
        m_buffer[inPos] = val;
        m_inPos.store(nextPos, std::memory_order_release);
        return true;
    }

    size_t push_n(const T* buffer, size_t size) noexcept {
        if (m_capacity == 0 || size == 0) { return 0; }
        const size_t avail = available_for_push();
        const size_t count = (size < avail) ? size : avail;
        if (count == 0) { return 0; }
        size_t inPos = m_inPos.load(std::memory_order_relaxed);
        const size_t firstChunk = (inPos + count <= m_capacity) ? count : (m_capacity - inPos);
        if constexpr (std::is_trivially_copyable_v<T>) {
            std::memcpy(&m_buffer[inPos], buffer, firstChunk * sizeof(T));
            if (count > firstChunk) {
                std::memcpy(&m_buffer[0], buffer + firstChunk, (count - firstChunk) * sizeof(T));
            }
        } else {
            for (size_t i = 0; i < count; ++i) {
                m_buffer[(inPos + i) % m_capacity] = buffer[i];
            }
        }
        inPos = (inPos + count) % m_capacity;
        m_inPos.store(inPos, std::memory_order_release);
        return count;
    }

    T pop() noexcept {
        if (m_capacity == 0) { return T{}; }
        const size_t outPos = m_outPos.load(std::memory_order_relaxed);
        if (outPos == m_inPos.load(std::memory_order_acquire)) {
            return T{};
        }
        T val = std::move(m_buffer[outPos]);
        const size_t nextPos = (outPos + 1 == m_capacity) ? 0 : outPos + 1;
        m_outPos.store(nextPos, std::memory_order_release);
        return val;
    }

    size_t pop_n(T* buffer, size_t size) noexcept {
        if (m_capacity == 0 || size == 0) { return 0; }
        const size_t avail = available();
        const size_t count = (size < avail) ? size : avail;
        if (count == 0) { return 0; }
        size_t outPos = m_outPos.load(std::memory_order_relaxed);
        const size_t firstChunk = (outPos + count <= m_capacity) ? count : (m_capacity - outPos);
        if constexpr (std::is_trivially_copyable_v<T>) {
            std::memcpy(buffer, &m_buffer[outPos], firstChunk * sizeof(T));
            if (count > firstChunk) {
                std::memcpy(buffer + firstChunk, &m_buffer[0], (count - firstChunk) * sizeof(T));
            }
        } else {
            for (size_t i = 0; i < count; ++i) {
                buffer[i] = std::move(m_buffer[(outPos + i) % m_capacity]);
            }
        }
        outPos = (outPos + count) % m_capacity;
        m_outPos.store(outPos, std::memory_order_release);
        return count;
    }

    T peek() const noexcept {
        if (m_capacity == 0) { return T{}; }
        const size_t outPos = m_outPos.load(std::memory_order_relaxed);
        if (outPos == m_inPos.load(std::memory_order_acquire)) {
            return T{};
        }
        return m_buffer[outPos];
    }

    template<typename Functor>
    void for_each(Functor&& fun) {
        if (m_capacity == 0) { return; }
        size_t outPos = m_outPos.load(std::memory_order_relaxed);
        const size_t inPos = m_inPos.load(std::memory_order_acquire);
        while (outPos != inPos) {
            if (!fun(m_buffer[outPos])) {
                break;
            }
            outPos = (outPos + 1 == m_capacity) ? 0 : outPos + 1;
        }
        m_outPos.store(outPos, std::memory_order_release);
    }

    template<typename Functor>
    void for_each_rev_requeue(Functor&& fun) {
        if (m_capacity == 0) { return; }
        size_t outPos = m_outPos.load(std::memory_order_relaxed);
        const size_t inPos = m_inPos.load(std::memory_order_acquire);
        if (outPos == inPos) { return; }
        size_t cur = (inPos == 0) ? m_capacity - 1 : inPos - 1;
        while (true) {
            if (!fun(m_buffer[cur])) {
                break;
            }
            if (cur == outPos) {
                break;
            }
            cur = (cur == 0) ? m_capacity - 1 : cur - 1;
        }
    }

protected:
    size_t m_capacity{0};
    std::atomic<size_t> m_inPos{0};
    std::atomic<size_t> m_outPos{0};
    std::unique_ptr<T[]> m_buffer;
};

} // namespace ghostl
