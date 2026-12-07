# Name: <Si Young Yoo> (<301602820>), <Angelina Lee> (<301635443>), <Mitchell Verma> (<301619990>)
"""The sending half of the protocol: Go-Back-N and Selective Repeat.

Stop-and-wait is Go-Back-N with a window of one, so build task 1 in a way that
task 2 can widen rather than replace.

Everything below the GIVEN line is written for you, including the argument
parser and the reading of the input file. Implement the class above it.
"""

import argparse
import socket
import sys
import threading
import time

import config
import segment
from segment import RDTSegment, RdtBuffer


class Sender:
    """One direction of a connection, from the application into the channel.

    Two threads. The application thread calls send() and close(); the network
    thread you start in start() owns the socket, receives acknowledgements and
    runs the retransmission timers. They share the window, so decide which lock
    protects which variable and write it down here -- you will be asked.

    Locks:
      buf.cv     - the buffer's Condition. Protects slots, base, next, limit,
                   closed. We only touch those through RdtBuffer methods
                   (plus getBaseNext, which just reads them).
      self.lock  - protects deadline, rcvWin, failed, timeouts, fin.
                   Never held during a socket call or putNext/handlet.
      finDone    - a threading.Event. The network thread sets it when the FIN
                   is acknowledged or the transfer fails. close() waits on it.
      nextIndex  - only used by the app thread, so no lock needed.
    If we need both locks we always take self.lock first, then buf.cv.

    Timer (GBN, one timer for the whole window):
      - send() starts it if it isn't running
      - an ACK that moves base restarts it, or stops it if nothing is left
      - on timeout: resend everything in [base, next) and restart it
      - duplicate ACKs don't touch it
      - the FIN uses the same deadline. close() sends it once the window is
        empty, the timer resends it on expiry, and FIN|ACK stops the timer
    """

    # give up after this many timeouts in a row with no progress (~4.5 s)
    MAX_TIMEOUTS = 30

    def __init__(self, sock, channelAddr, protocol):
        """Set up the window and the timers.

        The window is a segment.RdtBuffer. Size it with config.WINDOW for now.
        In task 5 you replace that with segment.checkWindow(protocol), which
        returns the same number but refuses to run when the configured window is
        too wide for the sequence space; leave it as config.WINDOW until you
        have written windowLimit, because checkWindow asks windowLimit for the
        answer and cannot work before it exists.

        The buffer owns base, next and the segments themselves, so this class
        never touches slots directly: it calls putNext to admit a segment, get
        to fetch one for retransmission, markAcked when an ACK arrives, and
        setLimit when flow control or congestion control narrows the window.

        Beside it you need the receiver's advertised window and your timer
        deadlines, and one threading.Lock of your own to protect them. That lock
        is yours and is not the buffer's: RdtBuffer has its own Condition
        guarding slots, base and next, and never needs yours. Two primitives,
        two jobs -- a Condition where a thread has to wait for the buffer to
        change, a plain Lock where it only has to read and write your own
        fields without another thread doing so at the same time.

        The indices the buffer keeps never wrap; reduce them into the sequence
        space only when a segment is built, so exactly one place in your code
        has to think about wrapping.

        Timers are deadlines, not threads. Keep the time by which an ACK must
        arrive, and None when no timer is running: one deadline for the whole
        window under Go-Back-N, one per segment under Selective Repeat --
        RDTSegment already has a `deadline` attribute for exactly that.
        Cancelling a timer is then an assignment. The value is config.RTO_INIT
        and it does not change; measuring the path is the bonus.
        """
    
        self.sock = sock
        self.channelAddr = channelAddr
        self.protocol = protocol

        #task5
        self.buf=RdtBuffer(segment.checkWindow(protocol)) 

        self.lock = threading.Lock()
        self.deadline = None         # None = timer not running
        self.rcvWin = config.WINDOW
        self.failed = None
        self.timeouts = 0
        self.fin = None                  # the FIN while it is unacknowledged
        self.finDone = threading.Event()

        self.nextIndex = 0  # index of the next new segment (not wrapped)
        self.thread = None

    def start(self):
        """Start the network thread.

        That thread is one loop and nothing else. Give the socket a short
        timeout -- a few milliseconds -- so it wakes whether or not a datagram
        arrived, and each time round:

            * if a datagram arrived, validate it and act on it: an ACK marks
              its segment, may advance base, and clears that segment's
              deadline. Task 3 also reads rcvWin off it and calls setLimit.
            * then compare time.monotonic() against the deadlines you kept and
              retransmit whatever has expired, emitting traceTimeout first.

        Do the socket call outside the buffer's Condition, never inside it.
        """
        # 5 ms timeout so the loop runs even when nothing arrives (drives the timer)
        self.sock.settimeout(0.005)
        self.thread = threading.Thread(target=self.networkLoop, daemon=True)
        self.thread.start()

    def send(self, payload):
        """Hand one segment's worth of data to the protocol.

        Blocks while the window is full, and returns True once the segment has
        been accepted for transmission, or False if the transfer has failed.

        One exception to blocking: if the receiver has advertised a window of
        zero and nothing is outstanding, no acknowledgement will ever arrive to
        reopen it, because there is nothing left to acknowledge. After
        config.PERSIST seconds, transmit anyway.
        """
        # nextIndex == buf.next here, since only this thread adds segments
        seg = RDTSegment(seqNum=segment.mask(self.nextIndex), payload=payload)

        # wait for room in the window
        while not self.buf.putNext(seg, timeout=config.PERSIST):
            with self.lock:
                if self.failed:
                    return False
                closed = (self.rcvWin == 0)
            # Force place seg into buffer after 'PERSIST' amount of tiem and if reciever is full
            # in case ACK sent by reciever telling sender there is more window room is lost
            if (closed and self.buf.outstanding() == 0):
                self.buf.putNext(seg, force=True)
                break
        self.nextIndex += 1

        #start global deadline if not running
        # start the timer before sending so a quick ACK can't miss it
        with self.lock:
            if self.deadline is None:
                self.deadline = time.monotonic() + config.RTO_INIT

        # add a deadline to the segment
        if self.protocol=="sr":
            seg.deadline=time.monotonic()+config.RTO_INIT

        self.sendSegment(seg)
        return True

    def close(self):
        """Wait for every segment to be acknowledged, then take the connection
        down: send a FIN, retransmit it if it is lost, and return True once it
        has been acknowledged. Return False if the connection could not be
        closed. Must return within a bounded time in either case.
        """
        # 1. wait until every data segment is acknowledged. This wait is
        #    bounded. If ACKs stop coming, checkTimer gives up after
        #    MAX_TIMEOUTS and closes buf.
        with self.buf.cv:
            self.buf.cv.wait_for(lambda: self.buf.next == self.buf.base
                                 or self.buf.closed)

        # 2. send the FIN. It takes the index the next data segment would have
        #    used, and runs on the same deadline as data segments.
        with self.lock:
            if self.failed:
                return False
            self.fin = RDTSegment(seqNum=segment.mask(self.nextIndex),
                                  flags=segment.FLAG_FIN)
            self.timeouts = 0
            self.deadline = time.monotonic() + config.RTO_INIT
            fin = self.fin
        self.sendSegment(fin)

        # 3. wait for FIN|ACK, or for checkTimer to give up on the FIN
        self.finDone.wait()
        with self.lock:
            return self.failed is None

    # ---- helpers (network thread) ----

    def networkLoop(self):
        while True:
            try:
                data, _ = self.sock.recvfrom(65535)
            except socket.timeout:
                data = None
            except OSError:
                return  # socket closed by main(), we're done

            if data is not None:
                self.handleAck(data)
            self.checkTimer()

    def handleAck(self, data):
        reason = RDTSegment.validate(data)
        if reason is not None:
            seq = self.seqForTrace(data)
            if reason == "checksum":
                segment.traceCorrupt(seq)
            else:
                segment.traceDrop(seq, reason)
            return

        seg = RDTSegment.unpack(data)
        if not seg.isAck:
            return  # sender should only ever get ACKs

        base, nxt = self.getBaseNext()

        with self.lock:
            self.rcvWin = seg.rcvWin

        # Read rcvWin to set limit on how many segments in flight allowed
        self.buf.setLimit(min(config.WINDOW, seg.rcvWin))

        segment.traceRecv(seg, base, nxt, self.currentWindow())  # state before the ACK

        # A FIN|ACK means the receiver has everything. Stop the timer and let
        # close() return.
        if seg.isFin:
            with self.lock:
                if self.fin is None or seg.ackNum != self.fin.seqNum:
                    return  # duplicate FIN|ACK
                self.fin = None
                self.deadline = None
            self.finDone.set()
            return

        # is ackNum one of the segments in flight? use inWindow, not <,
        # so this still works after the sequence numbers wrap
        inFlight = nxt - base
        if inFlight == 0 or not segment.inWindow(seg.ackNum, segment.mask(base), inFlight):
            return  # old/duplicate ACK

        # cumulative ACK: mark everything from base up to ackNum
        last = base + (seg.ackNum - segment.mask(base)) % segment.space()
        
        if self.protocol=="sr":
            #mark only the single accked segments
            ack_segment=self.buf.get(last)
            if ack_segment is not None:
                ack_segment.deadline = None#stop the timer for this segment
            self.buf.markAcked(last)
        
        else: #gbn behavior
            for i in range(base, last + 1):
                self.buf.markAcked(i)

        # check outstanding() while holding self.lock, otherwise send() could
        # add a segment in between and end up with no timer running
        with self.lock:
            self.timeouts = 0
            if self.buf.outstanding() > 0:
                self.deadline = time.monotonic() + config.RTO_INIT
            else:
                self.deadline = None

    def checkTimer(self):
        now = time.monotonic()
    
        if self.protocol=="sr":
            base,nxt=self.getBaseNext()
            expired = False
            for i in range(base,nxt): #checks every segment in flight
                seg=self.buf.get(i)
                if seg is None or seg.deadline is None:
                    continue

                if now >= seg.deadline:#if an individual segments timer has expired , resends only that segment
                    expired = True
                    segment.traceTimeout(segment.mask(i),base,nxt)
                    self.sendSegment(seg)
                    seg.deadline = now + config.RTO_INIT #resets the timer for this segment

            fin_tosend = None
            with self.lock: #if self.fin times out under SR , it gets retransmitted so the reciever can acknowledge it and let close() exit cleanly
                fin = self.fin
                fin_expired = fin is not None and self.deadline is not None and now>=self.deadline
                if fin_expired:
                    self.deadline = now + config.RTO_INIT
                    fin_tosend = fin
                if fin_expired or expired: # increment num of total timeouts and check if we hit the MAX num of timeouts
                    self.timeouts += 1
                    if self.timeouts > self.MAX_TIMEOUTS:
                        self.failed = "no ACK after %d retransmissions" % self.MAX_TIMEOUTS
                if self.failed: # If haven't gotten an ACK after really long -> end the server
                    self.buf.close()
                    self.finDone.set()
                    return                        

            if fin_tosend is not None:
                self.sendSegment(fin_tosend)

            return
                
        else: #GBN behavior(single window-wide timer retransmits all [base,nxt))
        
            with self.lock:
                if self.deadline is None or now < self.deadline:
                    return
                fin = self.fin
                if self.buf.outstanding() == 0 and fin is None:
                    self.deadline = None
                    return        
                
                self.timeouts += 1
                if self.timeouts > self.MAX_TIMEOUTS:
                    self.failed = "no ACK after %d retransmissions" % self.MAX_TIMEOUTS
                    self.deadline = None
                else:
                    # must reset this, otherwise it fires again on every loop
                    self.deadline = now + config.RTO_INIT
                failed = self.failed

            if failed:
                self.buf.close()     # wakes up send() if it's stuck in putNext
                self.finDone.set()   # and close() if it's waiting on the FIN
                return

        # GBN: resend the whole window, then the FIN if close() has sent it
        base, nxt = self.getBaseNext()
        segment.traceTimeout(segment.mask(base), base, nxt)
        for i in range(base, nxt):
            seg = self.buf.get(i)
            if seg is not None:
                self.sendSegment(seg)
        if fin is not None:
            self.sendSegment(fin)

    def sendSegment(self, seg):
        # don't call this while holding self.lock (currentWindow takes it)
        base, nxt = self.getBaseNext()
        try:
            self.sock.sendto(seg.pack(), self.channelAddr)
        except OSError:
            return  # socket already closed
        segment.traceSend(seg, base, nxt, self.currentWindow())

    def getBaseNext(self):
        # read both under the buffer's lock so they match each other
        with self.buf.cv:
            return self.buf.base, self.buf.next

    def currentWindow(self):
        # window we're actually using (for the trace); rcvWin matters from task 3
        with self.lock:
            return min(config.WINDOW, self.rcvWin)

    @staticmethod
    def seqForTrace(data):
        # number to print for a bad datagram: ackNum for ACKs, else seqNum
        if len(data) < segment.HEADER_LEN:
            return -1
        seg = RDTSegment.unpack(data)
        return seg.ackNum if seg.isAck else seg.seqNum


# ============================================================================
# GIVEN - do not modify anything below this line.
#
# Argument parsing, socket setup and the reading of the input file. The grading
# script invokes exactly these options, and none of this is what the project is
# teaching, so it is handed to you rather than assigned.
# ============================================================================

def parseArgs(argv):
    ap = argparse.ArgumentParser(description="CMPT 371 Project 3 - RDT sender")
    ap.add_argument("--channel", type=int, required=True,
                    help="the port channel.py printed for the sender side")
    ap.add_argument("--in", dest="inPath", required=True, help="file to send")
    ap.add_argument("--protocol", default="gbn", choices=("gbn", "sr"))
    ap.add_argument("--trace", default=None, help="write the event log here")
    return ap.parse_args(argv)


def openSocket():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind((config.HOST, 0))
    # A generous receive buffer: a burst of acknowledgements that arrives while
    # this program is busy elsewhere is otherwise dropped by the operating
    # system, and looks exactly like loss the channel never injected.
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4 * 1024 * 1024)
    return sock


def main(argv=None):
    args = parseArgs(argv if argv is not None else sys.argv[1:])
    if (not isinstance(segment.SEED, int) or isinstance(segment.SEED, bool)
            or segment.SEED <= 0):
        sys.exit("set SEED at the top of segment.py to your Canvas group number")
    segment.traceOpen(args.trace)

    data = open(args.inPath, "rb").read()
    sock = openSocket()
    sender = Sender(sock, (config.HOST, args.channel), args.protocol)
    sender.start()
    for i in range(0, len(data), config.MSS):
        if not sender.send(data[i:i + config.MSS]):
            break
    try:
        ok = sender.close()
    except NotImplementedError:
        # Graceful teardown is task 4. Until it is written, give the last window
        # time to be acknowledged and then exit cleanly, so that the tasks
        # before it are still graded on the bytes that arrived rather than on
        # how the connection ended. This costs two seconds and nothing else.
        time.sleep(2.0)
        ok = True
    sock.close()
    if not ok:
        print("transfer failed: %s" % (getattr(sender, "failed", None) or "unknown"),
              file=sys.stderr)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
