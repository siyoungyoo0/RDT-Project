# Name: <your full name> (<your student number>), <partner> (<their number>)
"""The receiving half of the protocol: Go-Back-N and Selective Repeat.

Go-Back-N keeps a receive window of one and buffers nothing. Selective Repeat
buffers out-of-order segments and acknowledges each one individually, and must
acknowledge again any segment it has already delivered.

Everything below the GIVEN line is written for you, including the argument
parser, the registration datagram and the writing of the output file.
Implement the class above it.
"""

import argparse
import socket
import sys
import threading
import time

import config
import segment
from segment import RDTSegment, RdtBuffer


class Receiver:
    """One direction of a connection, from the channel into the application.

    Two threads. The network thread you start in start() owns the socket and
    decides what to do with each arriving segment; the application thread calls
    receive() and blocks until there is something in order to hand it.

    Locks:
      buf.cv     - the buffer's Condition, as on the sender.
      self.lock  - protects lastFin. Never held during a socket call.

    lastFin is None until a FIN arrives. After that it holds the time the
    receiver last answered a FIN. waitClosed() lingers until LINGER seconds
    pass with no FIN.
    """

    # This is TCP's TIME_WAIT. Every FIN restarts it, so the receiver exits
    # only after the sender has gone LINGER seconds without resending its FIN.
    # 8 RTOs means about 7 FIN retransmissions in a row would all have to be
    # lost. The 2 second cap bounds how long the receiver waits after the
    # transfer.
    LINGER = min(2.0, 8 * config.RTO_INIT)

    def __init__(self, sock, channelAddr, protocol):
        """Set up the receive buffer.

        One segment.RdtBuffer of config.RCV_BUF slots holds everything. A
        segment enters it at the index its sequence number names and leaves it
        when the application reads that index, so in-order, exactly-once
        delivery comes out of the buffer rather than out of code you write, and
        the space left in it is what rcvWin advertises.

        Two indices matter and they are not the same:

            buf.base          the next index the APPLICATION has not read
            buf.firstEmpty()  the next index YOU have not received  (rcvBase)

        A slow application leaves segments sitting between them. Compare an
        arriving segment against firstEmpty(), never against base.

        Selective Repeat also needs the width of its receive window, which is
        config.WINDOW until task 5 and segment.checkWindow(protocol) afterward.
        Go-Back-N never needs it: its receive window is one segment.
        """
        # Set up recieve buffer
        self.buf = RdtBuffer(config.RCV_BUF)
        self.N = segment.checkWindow(protocol)
        self.sock = sock
        self.channelAddr = channelAddr
        self.protocol = protocol

        self.lock = threading.Lock()
        self.lastFin = None  # monotonic time of the last FIN we answered

    def start(self):
        """Start the network thread.

        One loop: read a datagram, validate() it, and decide. Compare seqNum
        against firstEmpty() and branch on the protocol -- a receive window of
        one for Go-Back-N, of N for Selective Repeat. Every
        branch either acknowledges or deliberately says nothing, and which is
        which is the protocol; see each task for the rules.

        Task 5 adds one hazard worth knowing about now. When a gap is filled,
        several buffered segments become deliverable at once, and putSeqNum can
        block if the application has not kept up -- on this thread, which then
        stops reading the socket. That is not a bug to fix here; it is what
        flow control in task 3 exists to prevent. Keep the socket call and the
        delivery outside the buffer's Condition and it stays survivable.
        """
        # Start the network thread
        # daemon=True means the thread will stop too if the main thread ended
        network_thread = threading.Thread(target=self.networkThread, daemon=True)
        network_thread.start()

    def networkThread(self):
        while(True):
            try:
            # Get data from socket (requires to be placed in a tuple)
                data, addr = self.sock.recvfrom(segment.HEADER_LEN + config.MSS)
            except OSError:
                return

            # Validate datagram (if it's not valid, discard it and continue reading from the socket)
            check_result = RDTSegment.validate(data)
            if ((check_result) is not None):

                # Find sequence num of invalid data if possible
                if len(data) >= segment.HEADER_LEN:
                    err_seq_num = RDTSegment.unpack(data).seqNum
                else:
                    err_seq_num = -1

                #only logs checksum errors
                if check_result =="checksum":
                # Log invalid datagram sequence num
                    segment.traceCorrupt(err_seq_num)
                else:
                    segment.traceDrop(err_seq_num,check_result)
                continue # read next data

            # Unpack datagram into RDT segment & log it
            seg = RDTSegment.unpack(data)
            with self.buf.cv:
                segment.traceRecv(seg, self.buf.base, self.buf.next, self.buf.freeSlots())
            
            rcvBase=self.buf.firstEmpty() #receiver window base

            with self.lock:
                finished = self.lastFin is not None

            if seg.isFin:
                # The sender sends FIN only after all data is acked, so its
                # seqNum is our rcvBase. Answer every copy, resends included.
                if seg.seqNum != segment.mask(rcvBase):
                    segment.traceDrop(seg.seqNum, "window")
                    continue
                with self.lock:
                    self.lastFin = time.monotonic()
                self.buf.close()  # receive() returns None once the buffer drains
                fin_ack = RDTSegment(ackNum=seg.seqNum,
                                     flags=segment.FLAG_ACK | segment.FLAG_FIN,
                                     rcvWin=self.buf.freeSlots())
                try:
                    self.sock.sendto(fin_ack.pack(), self.channelAddr)
                except OSError:
                    return
                with self.buf.cv:
                    base,nxt=self.buf.base,self.buf.next
                segment.traceSend(fin_ack, base, nxt, fin_ack.rcvWin)
                continue

            if finished:
                continue  # the stream has ended, so deliver nothing after the FIN

            # Handle ACK's with protocol selective Repeat
            if (self.protocol == "sr"): 
                self.handleSelectiveRepeat(seg, rcvBase)
                continue

            # Handle ACK's
            # 1. Send ACK if it's the segment we were waiting for AND if seg was succesfully buffered
            if seg.seqNum == segment.mask(rcvBase) and self.buf.putSeqNum(seg,rcvBase):
                ackNum=rcvBase

                #ack to send back to sender
                new_ack=RDTSegment(0, segment.mask(ackNum), segment.FLAG_ACK, self.buf.freeSlots())

                try:
                    self.sock.sendto(new_ack.pack(), self.channelAddr)
                except OSError:
                    return
                with self.buf.cv:
                    base,nxt=self.buf.base,self.buf.next
                segment.traceSend(new_ack,base,nxt, new_ack.rcvWin)

            # 2. Re-ACK most recent segment sucessfully recieved once more
            else:
                #buffer is full  
                segment.traceDrop(seg.seqNum, "window") # Log segment dropped cuz wasn't the expected one
                if rcvBase>0:  #if 0, seg 0 was lost and no valid data had been delivered
                    ackNum=rcvBase-1  #last succesively received expected segment
                    new_ack=RDTSegment(0,segment.mask(ackNum),segment.FLAG_ACK,self.buf.freeSlots())
                    try:
                        self.sock.sendto(new_ack.pack(),self.channelAddr) #packs ack header and checksum and transmit to channel
                    except OSError:
                        return
                    with self.buf.cv:
                        base,nxt=self.buf.base,self.buf.next
                    segment.traceSend(new_ack,base,nxt,self.buf.freeSlots())  
        
    def receive(self):
        """Return one segment's payload, in order, blocking until there is one.

        Return None once the sender has closed the connection and everything
        has been handed over. Each segment must be returned exactly once, ever,
        however many times it arrives.

        ran in the application thread
        """
        # Blocking wait til segment arrives in buffer to consume
        seg = self.buf.getNext()

        # Don't give the application data if the segment is wrong
        if (seg is None):
            return None

        # Log a segment payload successfully recieved to file & return the payload
        segment.traceDeliver(seg.seqNum, seg.length)
        return seg.payload

    def waitClosed(self):
        """Block until the connection has been taken down, and report whether
        it was taken down cleanly.

        After acknowledging a FIN, do not exit immediately: if that
        acknowledgement is lost the sender will ask again, and there is nobody
        left to answer. Wait a bounded time, answer any further FIN, and only
        then return.
        """
        while True:
            with self.lock:
                last = self.lastFin
            if last is None:
                return False  # the stream ended without a FIN
            remaining = last + self.LINGER - time.monotonic()
            if remaining <= 0:
                return True
            time.sleep(min(remaining, 0.05))

    def handleSelectiveRepeat(self, seg, rcvBase):
        # CASE 1: seg is within the window (expected or future seg)
        if (segment.inWindow(seg.seqNum, segment.mask(rcvBase), self.N)):

            # Find the index to place the out-of-order segment in order
            index = rcvBase + (seg.seqNum - segment.mask(rcvBase)) % segment.space()
            
            # Store the segment at index into the buffer
            if (self.buf.putSeqNum(seg, index)):
                new_ack = new_ack=RDTSegment(0, segment.mask(index), segment.FLAG_ACK, self.buf.freeSlots())
            # This is a duplicated segment
            elif (self.buf.get(index) is not None):
                segment.traceDrop(seg.seqNum, "dup")
                new_ack = new_ack=RDTSegment(0, segment.mask(index), segment.FLAG_ACK, self.buf.freeSlots())
            # Buffer has no room
            else:
                segment.traceDrop(seg.seqNum, "window")
                if (rcvBase > 0): 
                    new_ack = new_ack=RDTSegment(0, segment.mask(rcvBase - 1), segment.FLAG_ACK, self.buf.freeSlots())
                    try:
                        self.sock.sendto(new_ack.pack(), self.channelAddr)
                    except OSError:
                        return
                    with self.buf.cv:
                        base,nxt=self.buf.base,self.buf.next
                    segment.traceSend(new_ack,base,nxt, new_ack.rcvWin)
            
            # ACK segment sucessfully recieved OR previous segment processed if buf methods failed
            try:
                self.sock.sendto(new_ack.pack(), self.channelAddr)
            except OSError:
                return
            with self.buf.cv:
                base,nxt=self.buf.base,self.buf.next
            segment.traceSend(new_ack,base,nxt, new_ack.rcvWin)
            return

        # CASE 2: seg was already recieved + processed to application layer
        if (segment.inWindow(seg.seqNum, segment.mask(rcvBase - self.N), self.N)):

            # Drop the segment and Re-ACK to tell the sender we already got it
            segment.traceDrop(seg.seqNum, "dup")
            back = ((segment.mask(rcvBase) - seg.seqNum) % segment.space())
            prev_seg_index = rcvBase - back
            new_ack = new_ack=RDTSegment(0, segment.mask(prev_seg_index), segment.FLAG_ACK, self.buf.freeSlots())
            try:
                self.sock.sendto(new_ack.pack(), self.channelAddr)
            except OSError:
                return
            with self.buf.cv:
                base,nxt=self.buf.base,self.buf.next
            segment.traceSend(new_ack,base,nxt, new_ack.rcvWin)
            return

        # CASE 3: invalid/unwanted segment (log a segment was dropped)
        segment.traceDrop(seg.seqNum, "window")


# ============================================================================
# GIVEN - do not modify anything below this line.
#
# Argument parsing, socket setup, registration with the channel and the writing
# of the output file, including the --slow pacing that fills the receive buffer.
# The grading script invokes exactly these options, and none of this is what the
# project is teaching, so it is handed to you rather than assigned.
# ============================================================================

def parseArgs(argv):
    ap = argparse.ArgumentParser(description="CMPT 371 Project 3 - RDT receiver")
    ap.add_argument("--channel", type=int, required=True,
                    help="the port channel.py printed for the receiver side")
    ap.add_argument("--out", required=True, help="write the received file here")
    ap.add_argument("--protocol", default="gbn", choices=("gbn", "sr"))
    ap.add_argument("--trace", default=None, help="write the event log here")
    ap.add_argument("--slow", type=int, default=0,
                    help="milliseconds the application spends on each segment")
    return ap.parse_args(argv)


def openSocket(channelPort):
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind((config.HOST, 0))
    # A generous receive buffer: a burst that arrives while this program is
    # busy elsewhere is otherwise dropped by the operating system, and looks
    # exactly like loss the channel never injected.
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4 * 1024 * 1024)
    # One empty datagram announces this end to the channel, which has no other
    # way to learn where to forward. Empty datagrams are never forwarded.
    sock.sendto(b"", (config.HOST, channelPort))
    return sock


IDLE_EXIT = 5.0  # seconds without a delivered segment before giving up


def application(receiver, outPath, slowMs, progress):
    """Drain delivered payloads into the output file, optionally slowly."""
    with open(outPath, "wb") as out:
        while True:
            payload = receiver.receive()
            if payload is None:
                return
            out.write(payload)
            out.flush()
            progress[0] = time.monotonic()
            if slowMs:
                time.sleep(slowMs / 1000.0)


def main(argv=None):
    args = parseArgs(argv if argv is not None else sys.argv[1:])
    if (not isinstance(segment.SEED, int) or isinstance(segment.SEED, bool)
            or segment.SEED <= 0):
        sys.exit("set SEED at the top of segment.py to your Canvas group number")
    segment.traceOpen(args.trace)

    sock = openSocket(args.channel)
    receiver = Receiver(sock, (config.HOST, args.channel), args.protocol)
    receiver.start()

    # The application runs on its own thread so that this one can notice a
    # stream that has stopped arriving. Graceful teardown is task 4; until it is
    # written, nothing ever makes receive() return None and this program would
    # otherwise hang after the last segment, failing the earlier tasks as well.
    # Whatever was delivered has already been written, and the grading script
    # compares the file, so exiting here loses nothing that was received.
    progress = [time.monotonic()]
    worker = threading.Thread(target=application,
                              args=(receiver, args.out, args.slow, progress),
                              daemon=True)
    worker.start()
    while worker.is_alive():
        worker.join(timeout=0.25)
        if time.monotonic() - progress[0] > IDLE_EXIT:
            break
    ok = receiver.waitClosed() if not worker.is_alive() else True
    sock.close()
    if not ok:
        print("transfer failed: the sender stopped before closing", file=sys.stderr)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
