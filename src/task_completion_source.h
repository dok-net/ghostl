#pragma once
/*
task_completion_source.h - Single-core/ISR-safe C++20 coroutine completion source.
*/

#include <atomic>
#include <coroutine>
#include <memory>
#include <utility>

#ifndef ALWAYS_INLINE_ATTR
#if defined(__GNUC__)
#define ALWAYS_INLINE_ATTR __attribute__((always_inline))
#else
#define ALWAYS_INLINE_ATTR
#endif
#endif

namespace ghostl
{
template<typename T = void>
struct task_completion_source
{
    task_completion_source() = default;
    task_completion_source(const task_completion_source& other) noexcept : state(other.state) {}
    task_completion_source(task_completion_source&& other) noexcept
        : state(std::exchange(other.state, nullptr)) {}
    auto operator=(const task_completion_source& other) -> task_completion_source&
    {
        if (std::addressof(other) != this) state = other.state;
        return *this;
    }
    auto operator=(task_completion_source&& other) noexcept -> task_completion_source&
    {
        if (std::addressof(other) != this) state = std::exchange(other.state, nullptr);
        return *this;
    }

    auto set_value(T&& val) const -> void
    {
        if (bool expect{false}; !state->is_set.compare_exchange_strong(expect, true, std::memory_order_acq_rel))
            return;
        state->value = std::make_shared<T>(std::move(val));
        void* const done_addr = std::noop_coroutine().address();
        void* const prev = state->coroutine.exchange(done_addr, std::memory_order_acq_rel);
        if (prev && prev != done_addr)
        {
            auto handle = std::coroutine_handle<>::from_address(prev);
            if (!handle.done()) handle.resume();
        }
    }

    auto set_value(const T& val) const -> void ALWAYS_INLINE_ATTR
    {
        T v(val);
        set_value(std::move(v));
    }

    [[nodiscard]] auto token() const { return awaiter(state); }

private:
    struct state_type final
    {
        state_type() = default;
        state_type(const state_type&) = delete;
        state_type(state_type&&) noexcept = delete;
        auto operator=(const state_type&) -> state_type& = delete;
        auto operator=(state_type&&) noexcept -> state_type& = delete;

        std::atomic<bool> is_set{false};
        std::atomic<void*> coroutine{nullptr};
        std::shared_ptr<T> value;
    };

    struct awaiter final
    {
        awaiter() = delete;
        explicit awaiter(std::shared_ptr<state_type> _state) : state(std::move(_state)) {}
        awaiter(const awaiter&) = default;
        awaiter(awaiter&&) noexcept = default;
        auto operator=(const awaiter&) -> awaiter& = default;
        auto operator=(awaiter&&) noexcept -> awaiter& = default;

        bool await_ready() const noexcept
        {
            return state->coroutine.load(std::memory_order_acquire) == std::noop_coroutine().address();
        }
        bool await_suspend(std::coroutine_handle<> handle) const noexcept
        {
            void* const prev = state->coroutine.exchange(handle.address(), std::memory_order_acq_rel);
            return prev != std::noop_coroutine().address();
        }
        T await_resume() const noexcept { return *state->value; }

    private:
        std::shared_ptr<state_type> state;
    };

    std::shared_ptr<state_type> state{std::make_shared<state_type>()};
};

template<>
struct task_completion_source<void>
{
    task_completion_source() = default;
    task_completion_source(const task_completion_source& other) noexcept : state(other.state) {}
    task_completion_source(task_completion_source&& other) noexcept
        : state(std::exchange(other.state, nullptr)) {}
    auto operator=(const task_completion_source& other) -> task_completion_source&
    {
        if (std::addressof(other) != this) state = other.state;
        return *this;
    }
    auto operator=(task_completion_source&& other) noexcept -> task_completion_source&
    {
        if (std::addressof(other) != this) state = std::exchange(other.state, nullptr);
        return *this;
    }

    void set_value() const
    {
        if (bool expect{false}; !state->is_set.compare_exchange_strong(expect, true, std::memory_order_acq_rel))
            return;
        void* const done_addr = std::noop_coroutine().address();
        void* const prev = state->coroutine.exchange(done_addr, std::memory_order_acq_rel);
        if (prev && prev != done_addr)
        {
            auto handle = std::coroutine_handle<>::from_address(prev);
            if (!handle.done()) handle.resume();
        }
    }

    [[nodiscard]] auto token() const { return awaiter(state); }

private:
    struct state_type final
    {
        state_type() = default;
        state_type(const state_type&) = delete;
        state_type(state_type&&) noexcept = delete;
        auto operator=(const state_type&) -> state_type& = delete;
        auto operator=(state_type&&) noexcept -> state_type& = delete;

        std::atomic<bool> is_set{false};
        std::atomic<void*> coroutine{nullptr};
    };

    struct awaiter final
    {
        awaiter() = delete;
        explicit awaiter(std::shared_ptr<state_type> _state) : state(std::move(_state)) {}
        awaiter(const awaiter&) = default;
        awaiter(awaiter&&) noexcept = default;
        auto operator=(const awaiter&) -> awaiter& = default;
        auto operator=(awaiter&&) noexcept -> awaiter& = default;

        bool await_ready() const noexcept
        {
            return state->coroutine.load(std::memory_order_acquire) == std::noop_coroutine().address();
        }
        bool await_suspend(std::coroutine_handle<> handle) const noexcept
        {
            void* const prev = state->coroutine.exchange(handle.address(), std::memory_order_acq_rel);
            return prev != std::noop_coroutine().address();
        }
        constexpr void await_resume() const noexcept {}

    private:
        std::shared_ptr<state_type> state;
    };

    std::shared_ptr<state_type> state{std::make_shared<state_type>()};
};

} // namespace ghostl
