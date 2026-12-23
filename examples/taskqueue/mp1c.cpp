// circular_mp_test.cpp : Multi-producer / single-consumer async_queue stress test.

#include <iostream>
#include <chrono>
#include <vector>
#include <semaphore>
#include <thread>
#include <circular_queue.h>
#include <lfllist.h>
#include <async_queue.h>
#include <cancellation_token.h>
#include <run_task.h>
#include <FastScheduler.h>

#ifdef ARDUINO
#define PRINTF Serial.printf
#define PRINTLN Serial.println
#elif defined(__ZEPHYR__)
#include <zephyr/kernel.h>
#include <zephyr/arch/cpu.h>
#include <zephyr/sys/printk.h>
#define PRINTF printk
#define PRINTLN(s) printk("%s\n", (s))
#else
#define PRINTF printf
#define PRINTLN puts
#endif

#ifdef __ZEPHYR__
#include <zephyr/kernel.h>
namespace {
    long unsigned micros() { return static_cast<long unsigned>(k_uptime_get() * 1000UL); }
    long unsigned millis() { return static_cast<long unsigned>(k_uptime_get()); }
}
#elif !defined(ARDUINO)
namespace {
    long unsigned micros()
    {
        static auto start = std::chrono::steady_clock::now();
        return static_cast<long unsigned>(std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - start).count());
    }
    long unsigned millis()
    {
        static auto start = std::chrono::steady_clock::now();
        return static_cast<long unsigned>(std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - start).count());
    }
}
#endif

#if !defined(ARDUINO) && !defined(__ZEPHYR__)
std::binary_semaphore delay_scheduler(1);
#endif

struct schedule : std::suspend_always
{
    ghostl::cancellation_token ct;
    schedule(ghostl::cancellation_token _ct = {}) : ct(_ct) {}

    void await_suspend(std::coroutine_handle<> handle)
    {
        schedule_function([handle]() {
            if (handle && !handle.done()) handle.resume();
        });
#if !defined(ARDUINO) && !defined(__ZEPHYR__)
        delay_scheduler.release();
#endif
    }
};

struct qitem
{
    // producer id
    unsigned id;
    // monotonic increasing value
    unsigned val = 0;
};

const auto PRODUCER_THREAD_CNT = std::max(1u, std::thread::hardware_concurrency() / 2);
#ifdef _DEBUG
const unsigned TOTALMESSAGESTARGET = PRODUCER_THREAD_CNT * 1000000;
#else
const unsigned TOTALMESSAGESTARGET = PRODUCER_THREAD_CNT * 10000000;
#endif
const unsigned MESSAGES = TOTALMESSAGESTARGET / PRODUCER_THREAD_CNT;
circular_queue<std::thread> producer_threads(PRODUCER_THREAD_CNT);
ghostl::async_queue<qitem> queue;
std::vector<unsigned> checks(PRODUCER_THREAD_CNT);
unsigned total_rx{ 0 };

auto run_consumer(ghostl::cancellation_token ct = {}) -> ghostl::task<>
{
    (void)ct;
    while (total_rx < PRODUCER_THREAD_CNT * MESSAGES)
    {
        auto item = co_await queue.pop();
        co_await schedule();
        if (checks[item.id] != item.val)
        {
            PRINTF("thread #%u item mismatch (expected %u): %u\n", item.id, checks[item.id], item.val);
        }
        checks[item.id]++;
        total_rx++;
    }
    queue.flush();
    PRINTLN("consumer done");
}

void main_async_queue(ghostl::cancellation_token ct)
{
    using namespace std::chrono_literals;
    std::cerr << "Sending " << TOTALMESSAGESTARGET << " total message count" << std::endl;
    std::cerr << "Utilizing " << PRODUCER_THREAD_CNT << " producer threads" << std::endl;
    for (unsigned i = 0; i < PRODUCER_THREAD_CNT; ++i)
    {
        producer_threads.push(std::thread([i]() {
            for (unsigned c = 0; c < MESSAGES; ++c)
            {
                if (!queue.push({ i, c }))
                {
                    std::cerr << "queue full" << std::endl;
                    std::this_thread::sleep_for(10us);
                }
            }
            PRINTF("producer thread #%u done\n", i);
        }));
    }

    auto task = run_consumer(ct);
    auto runner = ghostl::run_task(std::move(task));
    runner.continue_with([ct]() {
        (void)ct;
        while (producer_threads.available())
        {
            auto thread = producer_threads.pop();
            thread.join();
        }

        if (total_rx != PRODUCER_THREAD_CNT * MESSAGES)
        {
            PRINTLN("total rx count != tx count on finish");
            exit(2);
        }
        for (unsigned i = 0; i < PRODUCER_THREAD_CNT; ++i)
        {
            if (checks[i] != MESSAGES)
            {
                PRINTF("thread #%u rx count != thread tx count on finish\n", i);
                exit(2);
            }
        }
        exit(0);
    });
    runner.resume();
}

ghostl::cancellation_token_source cts;

void setup()
{
#if defined(ARDUINO)
    Serial.begin(115200);
    while (!Serial) delay(1);
#endif

    auto ct = cts.token();
    main_async_queue(ct);
}

void loop()
{
    auto schedDelay_us = get_scheduled_recurrent_delay_us();

#if !defined(ARDUINO) && !defined(__ZEPHYR__)
    if (delay_scheduler.try_acquire_for(std::chrono::microseconds(schedDelay_us))) {}
#else
    (void)schedDelay_us;
#endif

    run_scheduled_functions();
}

#if !defined(ARDUINO) && !defined(__ZEPHYR__)
int main(int argc, char* argv[])
{
    (void)argc;
    (void)argv;
    setup();
    for (;;) loop();
    return 0;
}
#endif
