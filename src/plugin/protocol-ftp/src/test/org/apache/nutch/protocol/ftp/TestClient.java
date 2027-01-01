/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.nutch.protocol.ftp;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.Socket;
import java.net.SocketException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;

import javax.net.SocketFactory;

import org.apache.commons.net.ftp.FTPCmd;
import org.apache.commons.net.ftp.FTPReply;
import org.apache.commons.net.ftp.parser.UnixFTPEntryParser;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests that {@link Client} does not leak data connection sockets.
 * <p>
 * No FTP server or network is used. A stub client supplies the server replies,
 * and a stub socket records whether it was closed and simulates failures. See
 * FtpProtocolIT for tests against a server.
 */
public class TestClient {

  private static final byte[] DATA = "nutch".getBytes(StandardCharsets.UTF_8);

  private final StubSocket socket = new StubSocket();
  private final StubClient client = new StubClient();

  @BeforeEach
  void setUp() {
    client.setRemoteVerificationEnabled(false);
    client.setSocketFactory(new SocketFactory() {
      @Override
      public Socket createSocket(String host, int port) {
        return socket;
      }

      @Override
      public Socket createSocket(String host, int port, InetAddress local,
          int localPort) {
        throw new UnsupportedOperationException();
      }

      @Override
      public Socket createSocket(InetAddress host, int port) {
        throw new UnsupportedOperationException();
      }

      @Override
      public Socket createSocket(InetAddress host, int port,
          InetAddress local, int localPort) {
        throw new UnsupportedOperationException();
      }
    });
  }

  /**
   * A successfully opened data connection is returned open. Guards against the
   * cleanup on failure closing the socket of a good connection.
   */
  @Test
  void testDataConnectionIsLeftOpenForTheCaller() throws Exception {
    assertSame(socket,
        client.__openPassiveDataConnection(FTPCmd.RETR, "file"));
    assertFalse(socket.isClosed());
  }

  /**
   * The socket is closed if the control connection fails while the command is
   * sent, and the original exception is passed on to the caller.
   */
  @Test
  void testSocketClosedIfSendingCommandFails() {
    client.commandFailure = new IOException("command failed");
    IOException e = assertThrows(IOException.class, this::retrieveFile);
    assertSame(client.commandFailure, e);
    assertTrue(socket.isClosed());
  }

  /**
   * The socket is closed if the server refuses the command, here with reply 550
   * (file unavailable), and the caller gets
   * FtpExceptionCanNotHaveDataConnection.
   */
  @Test
  void testSocketClosedIfCommandIsRefused() {
    client.commandReply = FTPReply.FILE_UNAVAILABLE;
    assertThrows(FtpExceptionCanNotHaveDataConnection.class,
        this::retrieveFile);
    assertTrue(socket.isClosed());
  }

  /**
   * The socket is closed if the host of the data connection is not the host of
   * the control connection.
   */
  @Test
  void testSocketClosedIfRemoteHostVerificationFails() {
    client.setRemoteVerificationEnabled(true);
    assertThrows(FtpExceptionCanNotHaveDataConnection.class,
        this::retrieveFile);
    assertTrue(socket.isClosed());
  }

  /**
   * The socket is closed if the data timeout cannot be set, the last step before
   * the socket is returned.
   */
  @Test
  void testSocketClosedIfSettingTimeoutFails() {
    client.setDataTimeout(1000);
    socket.timeoutFails = true;
    assertThrows(SocketException.class, this::retrieveFile);
    assertTrue(socket.isClosed());
  }

  /**
   * A file is retrieved completely, and the data socket is already closed when
   * the final reply is read from the server. Some FTP servers depend on this
   * order.
   */
  @Test
  void testSocketClosedBeforeReplyIsRead() throws Exception {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    client.retrieveFile("file", out, -1);
    assertArrayEquals(DATA, out.toByteArray());
    assertTrue(client.socketClosedOnReply);
  }

  /**
   * The socket is closed if the data connection fails while a file is read.
   */
  @Test
  void testSocketClosedIfReadingFileFails() {
    socket.readFails = true;
    assertThrows(IOException.class, this::retrieveFile);
    assertTrue(socket.isClosed());
  }

  /**
   * The socket is closed if the data connection fails while a directory listing
   * is read.
   */
  @Test
  void testSocketClosedIfReadingListFails() {
    socket.readFails = true;
    assertThrows(IOException.class, () -> client.retrieveList("dir",
        new ArrayList<>(), -1, new UnixFTPEntryParser()));
    assertTrue(socket.isClosed());
  }

  private void retrieveFile() throws Exception {
    client.retrieveFile("file", new ByteArrayOutputStream(), -1);
  }

  /** A client which does not talk to any server. */
  private class StubClient extends Client {
    private int commandReply = FTPReply.FILE_STATUS_OK;
    private IOException commandFailure;
    private boolean socketClosedOnReply;

    @Override
    public int pasv() {
      return FTPReply.ENTERING_PASSIVE_MODE;
    }

    @Override
    public String[] getReplyStrings() {
      return new String[] { "227 Entering Passive Mode (127,0,0,1,4,1)" };
    }

    @Override
    public int sendCommand(FTPCmd command, String args) throws IOException {
      if (commandFailure != null) {
        throw commandFailure;
      }
      return commandReply;
    }

    @Override
    public boolean verifyRemote(Socket s) {
      return false;
    }

    @Override
    public InetAddress getRemoteAddress() {
      return InetAddress.getLoopbackAddress();
    }

    @Override
    public int getReply() {
      socketClosedOnReply = socket.isClosed();
      return FTPReply.CLOSING_DATA_CONNECTION;
    }
  }

  /** An unconnected socket serving a fixed content. */
  private static class StubSocket extends Socket {
    private boolean closed;
    private boolean readFails;
    private boolean timeoutFails;

    @Override
    public InputStream getInputStream() {
      if (!readFails) {
        return new ByteArrayInputStream(DATA);
      }
      return new InputStream() {
        @Override
        public int read() throws IOException {
          throw new IOException("read failed");
        }
      };
    }

    @Override
    public InetAddress getInetAddress() {
      return InetAddress.getLoopbackAddress();
    }

    @Override
    public synchronized void setSoTimeout(int timeout) throws SocketException {
      if (timeoutFails) {
        throw new SocketException("timeout failed");
      }
    }

    @Override
    public synchronized void close() {
      closed = true;
    }

    @Override
    public boolean isClosed() {
      return closed;
    }
  }
}
