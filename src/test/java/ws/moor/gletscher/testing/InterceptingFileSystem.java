/*
 * Copyright 2027 Patrick Moor <patrick@moor.ws>
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package ws.moor.gletscher.testing;

import java.io.IOException;
import java.net.URI;
import java.nio.channels.SeekableByteChannel;
import java.nio.file.AccessMode;
import java.nio.file.CopyOption;
import java.nio.file.DirectoryStream;
import java.nio.file.FileStore;
import java.nio.file.FileSystem;
import java.nio.file.LinkOption;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.PathMatcher;
import java.nio.file.WatchEvent;
import java.nio.file.WatchKey;
import java.nio.file.WatchService;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileAttribute;
import java.nio.file.attribute.FileAttributeView;
import java.nio.file.attribute.UserPrincipalLookupService;
import java.nio.file.spi.FileSystemProvider;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;

/**
 * Test {@link FileSystem} wrapper that lets tests inject filesystem changes (e.g. concurrent
 * deletions) right before {@code readAttributes} or {@code checkAccess} calls.
 */
public final class InterceptingFileSystem extends FileSystem {

  @FunctionalInterface
  public interface ReadAttributesHook {
    void run(Path path, LinkOption[] options) throws IOException;
  }

  @FunctionalInterface
  public interface CheckAccessHook {
    void run(Path path, AccessMode[] modes) throws IOException;
  }

  private final FileSystem inner;
  private final InterceptingProvider provider;
  private ReadAttributesHook beforeReadAttributes = (path, options) -> {};
  private CheckAccessHook beforeCheckAccess = (path, modes) -> {};

  public InterceptingFileSystem(FileSystem inner) {
    this.inner = inner;
    this.provider = new InterceptingProvider(inner.provider());
  }

  public void setBeforeReadAttributes(ReadAttributesHook hook) {
    this.beforeReadAttributes = hook;
  }

  public void setBeforeCheckAccess(CheckAccessHook hook) {
    this.beforeCheckAccess = hook;
  }

  private static Path unwrap(Path path) {
    return path instanceof InterceptingPath ip ? ip.inner : path;
  }

  private Path wrap(Path path) {
    return path == null ? null : new InterceptingPath(path, this);
  }

  @Override
  public FileSystemProvider provider() {
    return provider;
  }

  @Override
  public void close() throws IOException {
    inner.close();
  }

  @Override
  public boolean isOpen() {
    return inner.isOpen();
  }

  @Override
  public boolean isReadOnly() {
    return inner.isReadOnly();
  }

  @Override
  public String getSeparator() {
    return inner.getSeparator();
  }

  @Override
  public Iterable<Path> getRootDirectories() {
    return inner.getRootDirectories();
  }

  @Override
  public Iterable<FileStore> getFileStores() {
    return inner.getFileStores();
  }

  @Override
  public Set<String> supportedFileAttributeViews() {
    return inner.supportedFileAttributeViews();
  }

  @Override
  public Path getPath(String first, String... more) {
    return wrap(inner.getPath(first, more));
  }

  @Override
  public PathMatcher getPathMatcher(String syntaxAndPattern) {
    return inner.getPathMatcher(syntaxAndPattern);
  }

  @Override
  public UserPrincipalLookupService getUserPrincipalLookupService() {
    return inner.getUserPrincipalLookupService();
  }

  @Override
  public WatchService newWatchService() throws IOException {
    return inner.newWatchService();
  }

  private final class InterceptingProvider extends FileSystemProvider {
    private final FileSystemProvider delegate;

    InterceptingProvider(FileSystemProvider delegate) {
      this.delegate = delegate;
    }

    @Override
    public String getScheme() {
      return delegate.getScheme();
    }

    @Override
    public FileSystem newFileSystem(URI uri, Map<String, ?> env) throws IOException {
      return delegate.newFileSystem(uri, env);
    }

    @Override
    public FileSystem getFileSystem(URI uri) {
      return delegate.getFileSystem(uri);
    }

    @Override
    public Path getPath(URI uri) {
      return wrap(delegate.getPath(uri));
    }

    @Override
    public SeekableByteChannel newByteChannel(
        Path path, Set<? extends OpenOption> options, FileAttribute<?>... attrs)
        throws IOException {
      return delegate.newByteChannel(unwrap(path), options, attrs);
    }

    @Override
    public DirectoryStream<Path> newDirectoryStream(
        Path dir, DirectoryStream.Filter<? super Path> filter) throws IOException {
      DirectoryStream<Path> stream = delegate.newDirectoryStream(unwrap(dir), filter);
      return new DirectoryStream<>() {
        @Override
        public Iterator<Path> iterator() {
          Iterator<Path> it = stream.iterator();
          return new Iterator<>() {
            @Override
            public boolean hasNext() {
              return it.hasNext();
            }

            @Override
            public Path next() {
              return wrap(it.next());
            }
          };
        }

        @Override
        public void close() throws IOException {
          stream.close();
        }
      };
    }

    @Override
    public void createDirectory(Path dir, FileAttribute<?>... attrs) throws IOException {
      delegate.createDirectory(unwrap(dir), attrs);
    }

    @Override
    public void delete(Path path) throws IOException {
      delegate.delete(unwrap(path));
    }

    @Override
    public void copy(Path source, Path target, CopyOption... options) throws IOException {
      delegate.copy(unwrap(source), unwrap(target), options);
    }

    @Override
    public void move(Path source, Path target, CopyOption... options) throws IOException {
      delegate.move(unwrap(source), unwrap(target), options);
    }

    @Override
    public boolean isSameFile(Path path, Path path2) throws IOException {
      return delegate.isSameFile(unwrap(path), unwrap(path2));
    }

    @Override
    public boolean isHidden(Path path) throws IOException {
      return delegate.isHidden(unwrap(path));
    }

    @Override
    public FileStore getFileStore(Path path) throws IOException {
      return delegate.getFileStore(unwrap(path));
    }

    @Override
    public void checkAccess(Path path, AccessMode... modes) throws IOException {
      Path unwrapped = unwrap(path);
      beforeCheckAccess.run(unwrapped, modes);
      delegate.checkAccess(unwrapped, modes);
    }

    @Override
    public <V extends FileAttributeView> V getFileAttributeView(
        Path path, Class<V> type, LinkOption... options) {
      return delegate.getFileAttributeView(unwrap(path), type, options);
    }

    @Override
    public <A extends BasicFileAttributes> A readAttributes(
        Path path, Class<A> type, LinkOption... options) throws IOException {
      Path unwrapped = unwrap(path);
      beforeReadAttributes.run(unwrapped, options);
      return delegate.readAttributes(unwrapped, type, options);
    }

    @Override
    public Map<String, Object> readAttributes(Path path, String attributes, LinkOption... options)
        throws IOException {
      return delegate.readAttributes(unwrap(path), attributes, options);
    }

    @Override
    public void setAttribute(Path path, String attribute, Object value, LinkOption... options)
        throws IOException {
      delegate.setAttribute(unwrap(path), attribute, value, options);
    }
  }

  private static final class InterceptingPath implements Path {
    final Path inner;
    final InterceptingFileSystem fs;

    InterceptingPath(Path inner, InterceptingFileSystem fs) {
      this.inner = inner;
      this.fs = fs;
    }

    @Override
    public FileSystem getFileSystem() {
      return fs;
    }

    @Override
    public boolean isAbsolute() {
      return inner.isAbsolute();
    }

    @Override
    public Path getRoot() {
      return fs.wrap(inner.getRoot());
    }

    @Override
    public Path getFileName() {
      return fs.wrap(inner.getFileName());
    }

    @Override
    public Path getParent() {
      return fs.wrap(inner.getParent());
    }

    @Override
    public int getNameCount() {
      return inner.getNameCount();
    }

    @Override
    public Path getName(int index) {
      return fs.wrap(inner.getName(index));
    }

    @Override
    public Path subpath(int beginIndex, int endIndex) {
      return fs.wrap(inner.subpath(beginIndex, endIndex));
    }

    @Override
    public boolean startsWith(Path other) {
      return inner.startsWith(unwrap(other));
    }

    @Override
    public boolean endsWith(Path other) {
      return inner.endsWith(unwrap(other));
    }

    @Override
    public Path normalize() {
      return fs.wrap(inner.normalize());
    }

    @Override
    public Path resolve(Path other) {
      return fs.wrap(inner.resolve(unwrap(other)));
    }

    @Override
    public Path relativize(Path other) {
      return fs.wrap(inner.relativize(unwrap(other)));
    }

    @Override
    public URI toUri() {
      return inner.toUri();
    }

    @Override
    public Path toAbsolutePath() {
      return fs.wrap(inner.toAbsolutePath());
    }

    @Override
    public Path toRealPath(LinkOption... options) throws IOException {
      return fs.wrap(inner.toRealPath(options));
    }

    @Override
    public WatchKey register(
        WatchService watcher, WatchEvent.Kind<?>[] events, WatchEvent.Modifier... modifiers)
        throws IOException {
      return inner.register(watcher, events, modifiers);
    }

    @Override
    public int compareTo(Path other) {
      return inner.compareTo(unwrap(other));
    }

    @Override
    public boolean equals(Object obj) {
      return obj instanceof InterceptingPath other && inner.equals(other.inner);
    }

    @Override
    public int hashCode() {
      return inner.hashCode();
    }

    @Override
    public String toString() {
      return inner.toString();
    }
  }
}
