/*
 * Copyright 2018 Patrick Moor <patrick@moor.ws>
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

package ws.moor.gletscher.files;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Multimap;
import com.google.common.collect.TreeMultimap;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Stream;

public class FileSystemReader {

  public static class RootDirectoryException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public RootDirectoryException(Path directory, Throwable cause) {
      super("Cannot list root directory " + directory, cause);
    }
  }

  public interface Visitor<T> {
    T visit(Path directory, List<Entry> entries, Recursor<T> recursor);
  }

  public interface Recursor<T> {
    T recurse(Path directory);
  }

  public interface Observer {

    void unreadableDirectory(Path path);

    void directoryListingError(Path path, Exception e);
  }

  private final Set<Path> paths;
  private final Observer obsever;

  public FileSystemReader(Set<Path> paths, Observer observer) throws IOException {
    this.paths = new TreeSet<>();
    for (Path path : paths) {
      this.paths.add(path.toRealPath());
    }
    this.obsever = observer;
  }

  public <T> Map<Path, T> start(Visitor<T> visitor) {
    Multimap<Path, Path> pathToRoots = TreeMultimap.create();
    Set<Path> roots = new TreeSet<>();
    for (Path root : paths) {
      Path current = root;
      while (current.getParent() != null) {
        pathToRoots.put(current.getParent(), current);
        current = current.getParent();
      }
      Preconditions.checkState(root.getRoot().equals(current));
      roots.add(current);
    }
    removeRecursively(pathToRoots, paths);

    Recursor<T> recursor =
        new Recursor<T>() {
          @Override
          public T recurse(Path directory) {
            List<Entry> entries = new ArrayList<>();
            boolean isRootDirectory =
                roots.contains(directory)
                    || paths.contains(directory)
                    || pathToRoots.containsKey(directory);

            try {
              if (pathToRoots.containsKey(directory)) {
                // artificial directory, use only contents from in here
                for (Path child : pathToRoots.get(directory)) {
                  entries.add(createDirEntry(child));
                }
              } else {
                if (Files.isReadable(directory)) {
                  try (Stream<Path> stream = Files.list(directory)) {
                    for (Iterator<Path> it = stream.iterator(); it.hasNext(); ) {
                      Path child = it.next();
                      try {
                        entries.add(createDirEntry(child));
                      } catch (IOException | RuntimeException e) {
                        obsever.directoryListingError(directory, e);
                        if (paths.contains(child)) {
                          throw new RootDirectoryException(directory, e);
                        }
                      }
                    }
                  }
                } else {
                  obsever.unreadableDirectory(directory);
                  if (isRootDirectory) {
                    throw new RootDirectoryException(
                        directory, new IOException("Directory is not readable: " + directory));
                  }
                }
              }
            } catch (RootDirectoryException e) {
              throw e;
            } catch (IOException | RuntimeException e) {
              obsever.directoryListingError(directory, e);
              if (isRootDirectory) {
                throw new RootDirectoryException(directory, e);
              }
            }
            Collections.sort(entries);
            return visitor.visit(directory, entries, this);
          }

          private Entry createDirEntry(Path child) throws IOException {
            BasicFileAttributes attributes =
                Files.readAttributes(child, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
            return new Entry(child, attributes);
          }
        };

    Map<Path, T> result = new TreeMap<>();
    for (Path root : roots) {
      result.put(root, recursor.recurse(root));
    }
    return result;
  }

  private void removeRecursively(Multimap<Path, Path> map, Set<Path> keysToRemove) {
    for (Path key : keysToRemove) {
      Set<Path> children = ImmutableSet.copyOf(map.get(key));
      if (!children.isEmpty()) {
        map.removeAll(key);
        removeRecursively(map, children);
      }
    }
  }

  public static final class Entry implements Comparable<Entry> {
    public final Path path;
    public final BasicFileAttributes attributes;

    Entry(Path path, BasicFileAttributes attributes) {
      this.path = path;
      this.attributes = attributes;
    }

    @Override
    public String toString() {
      return String.format("%s(%s)", path, attributes);
    }

    @Override
    public int compareTo(Entry o) {
      return this.path.compareTo(o.path);
    }

    public boolean isDirectory() {
      return attributes.isDirectory();
    }

    public boolean isRegularFile() {
      return attributes.isRegularFile();
    }

    public boolean isSymbolicLink() {
      return attributes.isSymbolicLink();
    }
  }
}
