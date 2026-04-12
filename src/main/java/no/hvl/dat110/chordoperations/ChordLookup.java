package no.hvl.dat110.chordoperations;

import java.math.BigInteger;
import java.rmi.RemoteException;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import no.hvl.dat110.middleware.Message;
import no.hvl.dat110.middleware.Node;
import no.hvl.dat110.rpc.interfaces.NodeInterface;
import no.hvl.dat110.util.Util;

public class ChordLookup {

	private static final Logger logger = LogManager.getLogger(ChordLookup.class);
	private Node node;
	
	public ChordLookup(Node node) {
		this.node = node;
	}
	
	public NodeInterface findSuccessor(BigInteger key) throws RemoteException {
		
		NodeInterface succ = node.getSuccessor();
		
		if (succ == null) {
			return node;
		}
		
		BigInteger nodeID = node.getNodeID();
		BigInteger succID = succ.getNodeID();
		
		boolean cond = Util.checkInterval(key, nodeID.add(BigInteger.ONE), succID);
		
		if (cond) {
			return succ;
		}
		
		NodeInterface highest_pred = findHighestPredecessor(key);
		
		if (highest_pred == null || highest_pred.getNodeName().equals(node.getNodeName())) {
			return succ;
		}
		
		return highest_pred.findSuccessor(key);
	}
	
	private NodeInterface findHighestPredecessor(BigInteger ID) throws RemoteException {
		
		List<NodeInterface> fingers = node.getFingerTable();
		BigInteger nodeID = node.getNodeID();
		
		for (int i = fingers.size() - 1; i >= 0; i--) {
			
			NodeInterface finger = fingers.get(i);
			
			if (finger == null) {
				continue;
			}
			
			NodeInterface fstub = Util.getProcessStub(finger.getNodeName(), finger.getPort());
			
			if (fstub == null) {
				continue;
			}
			
			BigInteger fid = fstub.getNodeID();
			
			boolean cond = Util.checkInterval(
					fid,
					nodeID.add(BigInteger.ONE),
					ID.subtract(BigInteger.ONE)
			);
			
			if (cond) {
				return fstub;
			}
		}
		
		return node;
	}
	public void copyKeysFromSuccessor(NodeInterface succ) {
		
		Set<BigInteger> filekeys;
		try {
			if(succ.getNodeName().equals(node.getNodeName()))
				return;
			
			logger.info("copy file keys that are <= "+node.getNodeName()+" from successor "+ succ.getNodeName()+" to "+node.getNodeName());
			
			filekeys = new HashSet<>(succ.getNodeKeys());
			BigInteger nodeID = node.getNodeID();
			
			for(BigInteger fileID : filekeys) {

				if(fileID.compareTo(nodeID) <= 0) {
					logger.info("fileID="+fileID+" | nodeID= "+nodeID);
					node.addKey(fileID);
					Message msg = succ.getFilesMetadata().get(fileID);
					node.saveFileContent(msg.getNameOfFile(), fileID, msg.getBytesOfFile(), msg.isPrimaryServer());
					succ.removeKey(fileID);
					succ.getFilesMetadata().remove(fileID);
				}
			}
			
			logger.info("Finished copying file keys from successor "+ succ.getNodeName()+" to "+node.getNodeName());
		} catch (RemoteException e) {
			logger.error(e.getMessage());
		}
	}

	public void notify(NodeInterface pred_new) throws RemoteException {
		
		NodeInterface pred_old = node.getPredecessor();
		
		if(pred_old == null) {
			node.setPredecessor(pred_new);
			return;
		}
		
		else if(pred_new.getNodeName().equals(node.getNodeName())) {
			node.setPredecessor(null);
			return;
		} else {
			BigInteger nodeID = node.getNodeID();
			BigInteger pred_oldID = pred_old.getNodeID();
			BigInteger pred_newID = pred_new.getNodeID();
			
			boolean cond = Util.checkInterval(pred_newID, pred_oldID.add(BigInteger.ONE), nodeID);
			if(cond) {		
				node.setPredecessor(pred_new);
			}	
		}		
	}
}