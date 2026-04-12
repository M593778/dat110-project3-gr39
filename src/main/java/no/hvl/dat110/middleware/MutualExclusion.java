package no.hvl.dat110.middleware;

import java.rmi.RemoteException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import no.hvl.dat110.rpc.interfaces.NodeInterface;
import no.hvl.dat110.util.LamportClock;
import no.hvl.dat110.util.Util;

public class MutualExclusion {
		
	private static final Logger logger = LogManager.getLogger(MutualExclusion.class);

	private boolean CS_BUSY = false;
	private boolean WANTS_TO_ENTER_CS = false;
	private List<Message> queueack;
	private List<Message> mutexqueue;
	
	private LamportClock clock;
	private Node node;
	
	public MutualExclusion(Node node) throws RemoteException {
		this.node = node;
		clock = new LamportClock();
		queueack = new ArrayList<>();
		mutexqueue = new ArrayList<>();
	}
	
	public synchronized void acquireLock() {
		CS_BUSY = true;
	}
	
	public synchronized void releaseLocks() {
		WANTS_TO_ENTER_CS = false;
		CS_BUSY = false;
	}
	
	public boolean doMutexRequest(Message message, byte[] updates) throws RemoteException {
		
		logger.info(node.nodename + " wants to access CS");
		
		synchronized (this) {
			queueack.clear();
			mutexqueue.clear();
			
			clock.increment();
			message.setClock(clock.getClock());
			
			WANTS_TO_ENTER_CS = true;
		}
		
		List<Message> voters = removeDuplicatePeersBeforeVoting();
		multicastMessage(message, voters);
		
		int retries = 40;
		while (retries-- > 0) {
			if (areAllMessagesReturned(voters.size())) {
				acquireLock();
				node.broadcastUpdatetoPeers(updates);
				releaseLocks();
				
				synchronized (this) {
					mutexqueue.clear();
				}
				
				return true;
			}
			
			try {
				Thread.sleep(50);
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				break;
			}
		}
		
		synchronized (this) {
			WANTS_TO_ENTER_CS = false;
		}
		
		return false;
	}
	
	private void multicastMessage(Message message, List<Message> activenodes) throws RemoteException {
		
		logger.info("Number of peers to vote = " + activenodes.size());
		
		for (Message peer : activenodes) {
			NodeInterface stub = Util.getProcessStub(peer.getNodeName(), peer.getPort());
			if (stub != null) {
				stub.onMutexRequestReceived(message);
			}
		}
	}
	
	public synchronized void onMutexRequestReceived(Message message) throws RemoteException {
		
		clock.increment();
		
		if (message.getNodeName().equals(node.getNodeName())) {
			message.setAcknowledged(true);
			onMutexAcknowledgementReceived(message);
			return;
		}
		
		int caseid = -1;
		
		if (!CS_BUSY && !WANTS_TO_ENTER_CS) {
			caseid = 0;
		} else if (CS_BUSY) {
			caseid = 1;
		} else if (!CS_BUSY && WANTS_TO_ENTER_CS) {
			caseid = 2;
		}
		
		doDecisionAlgorithm(message, mutexqueue, caseid);
	}
	
	public synchronized void doDecisionAlgorithm(Message message, List<Message> queue, int condition) throws RemoteException {
		
		String procName = message.getNodeName();
		int port = message.getPort();
		
		switch(condition) {
		
			case 0: {
				NodeInterface stub = Util.getProcessStub(procName, port);
				if (stub != null) {
					message.setAcknowledged(true);
					stub.onMutexAcknowledgementReceived(message);
				}
				break;
			}
		
			case 1: {
				queue.add(message);
				break;
			}
			
			case 2: {
				int senderClock = message.getClock();
				int myClock = node.getMessage().getClock();
				
				boolean senderWins = false;
				
				if (senderClock < myClock) {
					senderWins = true;
				} else if (senderClock == myClock) {
					if (message.getNodeID().compareTo(node.getMessage().getNodeID()) < 0) {
						senderWins = true;
					}
				}
				
				if (senderWins) {
					NodeInterface stub = Util.getProcessStub(procName, port);
					if (stub != null) {
						message.setAcknowledged(true);
						stub.onMutexAcknowledgementReceived(message);
					}
				} else {
					queue.add(message);
				}
				
				break;
			}
			
			default:
				break;
		}
	}
	
	public synchronized void onMutexAcknowledgementReceived(Message message) throws RemoteException {
		queueack.add(message);
	}
	
	public void multicastReleaseLocks(Set<Message> activenodes) {
		logger.info("Releasing locks from = " + activenodes.size());
		
		activenodes.forEach(peer -> {
			try {
				NodeInterface stub = Util.getProcessStub(peer.getNodeName(), peer.getPort());
				if (stub != null) {
					stub.releaseLocks();
				}
			} catch (RemoteException e) {
				e.printStackTrace();
			}
		});
	}
	
	private synchronized boolean areAllMessagesReturned(int numvoters) throws RemoteException {
		logger.info(node.getNodeName() + ": size of queueack = " + queueack.size());
		
		if (queueack.size() == numvoters) {
			queueack.clear();
			return true;
		}
		
		return false;
	}
	
	private List<Message> removeDuplicatePeersBeforeVoting() {
		
		List<Message> uniquepeer = new ArrayList<>();
		for (Message p : node.activenodesforfile) {
			boolean found = false;
			for (Message p1 : uniquepeer) {
				if (p.getNodeName().equals(p1.getNodeName())) {
					found = true;
					break;
				}
			}
			if (!found)
				uniquepeer.add(p);
		}
		return uniquepeer;
	}
}