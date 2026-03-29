#!/usr/bin/env python3
"""Inter-process communication pipe simulator with bounded buffer."""
import sys
from collections import deque
import threading

class Pipe:
    def __init__(self, capacity=16):
        self.buffer = deque(maxlen=capacity)
        self.capacity, self.closed = capacity, False
        self.lock = threading.Lock()
    def write(self, data):
        if self.closed: raise IOError("Pipe closed")
        with self.lock:
            if len(self.buffer) >= self.capacity: return False
            self.buffer.append(data); return True
    def read(self):
        with self.lock:
            if self.buffer: return self.buffer.popleft()
            if self.closed: return None
            return None
    def close(self): self.closed = True
    def available(self):
        with self.lock: return len(self.buffer)

class MessageQueue:
    def __init__(self):
        self.queues = {}; self.lock = threading.Lock()
    def send(self, channel, msg):
        with self.lock:
            self.queues.setdefault(channel, deque()).append(msg)
    def receive(self, channel):
        with self.lock:
            q = self.queues.get(channel)
            if q: return q.popleft()
            return None
    def pending(self, channel):
        with self.lock: return len(self.queues.get(channel, []))

def main():
    if len(sys.argv) < 2: print("Usage: ipc_pipe.py <demo|test>"); return
    if sys.argv[1] == "test":
        p = Pipe(4)
        assert p.write("a"); assert p.write("b")
        assert p.read() == "a"; assert p.read() == "b"
        assert p.read() is None
        for i in range(4): assert p.write(i)
        assert not p.write("overflow")  # full
        assert p.available() == 4
        p.close()
        try: p.write("x"); assert False
        except IOError: pass
        assert p.read() == 0  # can still drain
        # MessageQueue
        mq = MessageQueue()
        mq.send("ch1", "hello"); mq.send("ch1", "world"); mq.send("ch2", "foo")
        assert mq.receive("ch1") == "hello"
        assert mq.pending("ch1") == 1
        assert mq.receive("ch2") == "foo"
        assert mq.receive("ch3") is None
        print("All tests passed!")
    else:
        p = Pipe(8)
        for i in range(5): p.write(f"msg_{i}")
        while True:
            m = p.read()
            if m is None: break
            print(f"Read: {m}")

if __name__ == "__main__": main()
