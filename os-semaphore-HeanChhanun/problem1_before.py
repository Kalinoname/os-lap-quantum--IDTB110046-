import threading
import random
import time

BUFFER_SIZE = 100
PRODUCER_COUNT = 3

buffer = [None] * BUFFER_SIZE
in_index = 0
out_index = 0


def producer(pid):
    global in_index

    while True:
        p1 = pid * 1000 + random.randint(1, 99)
        p2 = pid * 1000 + random.randint(1, 99)

        pos = in_index
        buffer[pos] = p1
        time.sleep(0.001)
        buffer[pos + 1] = p2

        print(f"Producer {pid} inserted pair ({p1}, {p2}) at [{pos}, {pos + 1}]")

        time.sleep(0.001)
        in_index = (in_index + 2) % BUFFER_SIZE

        time.sleep(0.2)


def consumer():
    global out_index

    while True:
        pos = out_index
        p1 = buffer[pos]
        time.sleep(0.001)
        p2 = buffer[pos + 1]

        print(f"Consumer fetched pair ({p1}, {p2}) from [{pos}, {pos + 1}]")
        print(f"Consumer packaged and shipped ({p1}, {p2})\n")

        time.sleep(0.001)
        out_index = (out_index + 2) % BUFFER_SIZE

        time.sleep(0.3)


def main():
    random.seed()

    threads = []

    for i in range(PRODUCER_COUNT):
        t = threading.Thread(target=producer, args=(i + 1,))
        t.daemon = True
        t.start()
        threads.append(t)

    c = threading.Thread(target=consumer)
    c.daemon = True
    c.start()
    threads.append(c)

    while True:
        time.sleep(1)


if __name__ == "__main__":
    main()