package no.hvl.dat110.main;

import java.util.Set;

import no.hvl.dat110.middleware.Message;
import no.hvl.dat110.middleware.NodeServer;
import no.hvl.dat110.rpc.interfaces.NodeInterface;
import no.hvl.dat110.util.FileManager;
import no.hvl.dat110.util.Util;

public class RunSystem {

	public static void main(String[] args) throws Exception {

		System.out.println("Starting nodes...");

		// Start 5 nodes
		new NodeServer("process1", 9091);
		Thread.sleep(1000);
		new NodeServer("process2", 9092);
		Thread.sleep(1000);
		new NodeServer("process3", 9093);
		Thread.sleep(1000);
		new NodeServer("process4", 9094);
		Thread.sleep(1000);
		new NodeServer("process5", 9095);

		System.out.println("Nodes started. Waiting for stabilization...");
		Thread.sleep(12000);

		// Distribute files
		System.out.println("Distributing files...");
		String path = "src/test/resources/files/";
		String[] files = {"file1.txt","file2.txt","file3.txt","file4.txt","file5.txt"};

		NodeInterface p1 = Util.getProcessStub("process1", 9091);
		FileManager fm = new FileManager(p1, Util.numReplicas);

		for (String fname : files) {
			fm.setFilepath(path + fname);
			fm.readFile();
			fm.distributeReplicastoPeers();
		}

		Thread.sleep(5000);

		// Simulate client update
		System.out.println("Performing file update...");

		String filename = "file3";
		String newcontent = "UPDATED CONTENT FROM MAIN";

		Set<Message> peers = fm.requestActiveNodesForFile(filename);

		NodeInterface primary = fm.findPrimaryOfItem();
		System.out.println("Primary node: " + primary.getNodeName());

		primary.requestRemoteWriteOperation(newcontent.getBytes(), peers);

		System.out.println("Update sent to replicas!");
		System.out.println("Reading updated content from nodes:");

		for (Message peer : peers) {
			NodeInterface node = Util.getProcessStub(peer.getNodeName(), peer.getPort());
			Message filemeta = node.getFilesMetadata(peer.getHashOfFile());

			System.out.println(peer.getNodeName() + " -> " + new String(filemeta.getBytesOfFile()));
		}

		System.out.println("\nSYSTEM RUNNING");
	}
}