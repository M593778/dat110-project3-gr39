package no.hvl.dat110.util;

import java.math.BigInteger;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

public class Hash { 
	
	public static BigInteger hashOf(String entity) {	
		try {
			MessageDigest md = MessageDigest.getInstance("MD5");
			byte[] digest = md.digest(entity.getBytes("UTF-8"));
			return new BigInteger(1, digest);
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}
	
	public static BigInteger addressSize() {
		return BigInteger.valueOf(2).pow(bitSize());
	}
	
	public static int bitSize() {
		try {
			MessageDigest md = MessageDigest.getInstance("MD5");
			return md.getDigestLength() * 8;
		} catch (NoSuchAlgorithmException e) {
			throw new RuntimeException(e);
		}
	}
	
	public static String toHex(byte[] digest) {
		StringBuilder strbuilder = new StringBuilder();
		for(byte b : digest) {
			strbuilder.append(String.format("%02x", b & 0xff));
		}
		return strbuilder.toString();
	}
}