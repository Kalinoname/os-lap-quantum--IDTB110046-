import threading
import random
import time

BUFFER_SIZE = 100
PRODUCER_COUNT = 3
ROUNDS = 5

buffer = [None] * BUFFER_SIZE
in_index = 0
out_index = 0

emptyPairs = threading.Semaphore(50)
fullPairs = threading.Semaphore(0)
mutex = threading.Semaphore(1)


def producer(pid):
    global in_index

    for _ in range(ROUNDS):
        p1 = pid * 1000 + random.randint(1, 99)
        p2 = pid * 1000 + random.randint(1, 99)

        emptyPairs.acquire()
        mutex.acquire()

        buffer[in_index] = p1
        buffer[in_index + 1] = p2
        print(f"Producer {pid} inserted pair ({p1}, {p2}) at [{in_index}, {in_index + 1}]")

        in_index = (in_index + 2) % BUFFER_SIZE

        mutex.release()
        fullPairs.release()

        time.sleep(0.2)


def consumer():
    global out_index

    for _ in range(PRODUCER_COUNT * ROUNDS):
        fullPairs.acquire()
        mutex.acquire()

        p1 = buffer[out_index]
        p2 = buffer[out_index + 1]
        print(f"Consumer fetched pair ({p1}, {p2}) from [{out_index}, {out_index + 1}]")

        out_index = (out_index + 2) % BUFFER_SIZE

        mutex.release()
        emptyPairs.release()

        print(f"Consumer packaged and shipped ({p1}, {p2})\n")
        time.sleep(0.3)


def main():
    random.seed()

    threads = []

    for i in range(PRODUCER_COUNT):
        t = threading.Thread(target=producer, args=(i + 1,))
        t.start()
        threads.append(t)

    c = threading.Thread(target=consumer)
    c.start()
    threads.append(c)

    for t in threads:
        t.join()

    print("Program finished.")


if __name__ == "__main__":
    main()