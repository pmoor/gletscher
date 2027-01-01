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

import com.google.common.base.Strings;
import com.google.common.collect.ImmutableSet;
import com.google.common.jimfs.Configuration;
import com.google.common.jimfs.Jimfs;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

import java.io.ByteArrayOutputStream;
import java.nio.file.FileSystem;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import ws.moor.gletscher.testing.InterceptingFileSystem;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

@RunWith(JUnit4.class)
public class FileSystemReaderTest {

  @Test
  public void testMultipleRootsOnWindows() throws Exception {
    Configuration config = Configuration.windows().toBuilder().setRoots("C:\\", "D:\\").build();
    FileSystem fs = Jimfs.newFileSystem(config);
    Set<Path> paths =
        ImmutableSet.of(
            fs.getPath("C:\\home\\pmoor"), fs.getPath("D:\\root"), fs.getPath("D:\\var\\log"));
    for (Path path : paths) {
      Files.createDirectories(path);
    }
    Files.createFile(fs.getPath("C:\\home\\pmoor\\should-be-included.TXT"));
    Files.createDirectories(fs.getPath("C:\\home\\pmoor\\child"));
    Files.createFile(fs.getPath("C:\\home\\pmoor\\child\\should-be-included.TXT"));
    Files.createFile(fs.getPath("C:\\home\\do-not-include.TXT"));
    Files.createFile(fs.getPath("D:\\do-not-include.TXT"));

    ByteArrayOutputStream baos = new ByteArrayOutputStream();

    FileSystemReader reader = new FileSystemReader(paths, new FileSystemReader.Observer() {
      @Override
      public void unreadableDirectory(Path path) { }
      @Override
      public void directoryListingError(Path path, Exception e) { }
    });

    StringBuilder output = new StringBuilder();
    AtomicInteger level = new AtomicInteger(0);
    Map<Path, Integer> sum =
        reader.start(
            new FileSystemReader.Visitor<Integer>() {
              @Override
              public Integer visit(
                  Path directory,
                  List<FileSystemReader.Entry> entries,
                  FileSystemReader.Recursor<Integer> recursor) {
                output.append(Strings.repeat(" ", level.get()));
                output.append(directory.toString()).append("\n");
                level.incrementAndGet();
                int sum = 1;
                for (FileSystemReader.Entry entry : entries) {
                  sum += recursor.recurse(entry.path);
                }
                level.decrementAndGet();
                output.append(Strings.repeat(" ", level.get()));
                output.append(sum).append("\n");
                return sum;
              }
            });

    assertThat(output.toString())
        .isEqualTo(
            "C:\\\n"
                + " C:\\home\n"
                + "  C:\\home\\pmoor\n"
                + "   C:\\home\\pmoor\\child\n"
                + "    C:\\home\\pmoor\\child\\should-be-included.TXT\n"
                + "    1\n"
                + "   2\n"
                + "   C:\\home\\pmoor\\should-be-included.TXT\n"
                + "   1\n"
                + "  4\n"
                + " 5\n"
                + "6\n"
                + "D:\\\n"
                + " D:\\root\n"
                + " 1\n"
                + " D:\\var\n"
                + "  D:\\var\\log\n"
                + "  1\n"
                + " 2\n"
                + "4\n");
    assertThat(sum).hasSize(2);
    assertThat(sum).containsEntry(fs.getPath("C:\\"), 6);
    assertThat(sum).containsEntry(fs.getPath("D:\\"), 4);
  }

  @Test
  public void testMissingIncludeRootSiblingThrows() throws Exception {
    try (FileSystem fs = Jimfs.newFileSystem(Configuration.unix())) {
      Path internal = fs.getPath("/Volumes/Internal");
      Path external = fs.getPath("/Volumes/External");
      Files.createDirectories(internal);
      Files.createDirectories(external);
      Files.writeString(internal.resolve("keep.txt"), "keep");

      List<Path> errorPaths = new ArrayList<>();
      List<Exception> errors = new ArrayList<>();
      FileSystemReader reader =
          new FileSystemReader(
              ImmutableSet.of(internal, external),
              new FileSystemReader.Observer() {
                @Override
                public void unreadableDirectory(Path path) {}

                @Override
                public void directoryListingError(Path path, Exception e) {
                  errorPaths.add(path);
                  errors.add(e);
                }
              });

      Files.delete(external);
      List<Path> visited = new ArrayList<>();

      assertThrows(
          FileSystemReader.RootDirectoryException.class,
          () ->
              reader.start(
                  (directory, entries, recursor) -> {
                    visited.add(directory);
                    for (FileSystemReader.Entry entry : entries) {
                      if (entry.isDirectory()) {
                        recursor.recurse(entry.path);
                      }
                    }
                    return null;
                  }));

      assertThat(errorPaths).containsExactly(fs.getPath("/Volumes"));
      assertThat(errors).hasSize(1);
      assertThat(errors.get(0)).isInstanceOf(NoSuchFileException.class);
      assertThat(errors.get(0).getMessage()).contains("/Volumes/External");
      assertThat(visited).doesNotContain(fs.getPath("/Volumes"));
    }
  }

  @Test
  public void testDeletedSingleIncludeRootThrows() throws Exception {
    try (FileSystem fs = Jimfs.newFileSystem(Configuration.unix())) {
      Path root = fs.getPath("/data");
      Files.createDirectories(root);

      List<String> errorPaths = new ArrayList<>();
      List<Exception> errors = new ArrayList<>();
      FileSystemReader reader =
          new FileSystemReader(
              ImmutableSet.of(root),
              new FileSystemReader.Observer() {
                @Override
                public void unreadableDirectory(Path path) {}

                @Override
                public void directoryListingError(Path path, Exception e) {
                  errorPaths.add(path.toString());
                  errors.add(e);
                }
              });

      Files.delete(root);
      List<String> visited = new ArrayList<>();

      assertThrows(
          FileSystemReader.RootDirectoryException.class,
          () ->
              reader.start(
                  (directory, entries, recursor) -> {
                    visited.add(directory.toString());
                    for (FileSystemReader.Entry entry : entries) {
                      if (entry.isDirectory()) {
                        recursor.recurse(entry.path);
                      }
                    }
                    return null;
                  }));

      assertThat(errorPaths).containsExactly("/");
      assertThat(errors).hasSize(1);
      assertThat(errors.get(0)).isInstanceOf(NoSuchFileException.class);
      assertThat(errors.get(0).getMessage()).contains("/data");
      assertThat(visited).doesNotContain("/");
    }
  }

  @Test
  public void testUnreadableIncludeRootThrows() throws Exception {
    try (FileSystem realFs = Jimfs.newFileSystem(Configuration.unix())) {
      Path root = realFs.getPath("/data");
      Files.createDirectories(root);

      InterceptingFileSystem fs = new InterceptingFileSystem(realFs);
      fs.setBeforeCheckAccess(
          (path, modes) -> {
            if (path.toString().equals("/data")) {
              Files.deleteIfExists(path);
            }
          });

      List<String> unreadable = new ArrayList<>();
      FileSystemReader reader =
          new FileSystemReader(
              ImmutableSet.of(fs.getPath("/data")),
              new FileSystemReader.Observer() {
                @Override
                public void unreadableDirectory(Path path) {
                  unreadable.add(path.toString());
                }

                @Override
                public void directoryListingError(Path path, Exception e) {}
              });

      List<String> visited = new ArrayList<>();
      assertThrows(
          FileSystemReader.RootDirectoryException.class,
          () ->
              reader.start(
                  (directory, entries, recursor) -> {
                    visited.add(directory.toString());
                    for (FileSystemReader.Entry entry : entries) {
                      if (entry.isDirectory()) {
                        recursor.recurse(entry.path);
                      }
                    }
                    return null;
                  }));

      assertThat(unreadable).containsExactly("/data");
      assertThat(visited).doesNotContain("/data");
    }
  }

  @Test
  public void testMissingChildInRealDirectoryPreservesSiblings() throws Exception {
    try (FileSystem realFs = Jimfs.newFileSystem(Configuration.unix())) {
      Path data = realFs.getPath("/data");
      Files.createDirectories(data);
      Files.writeString(data.resolve("a.txt"), "a");
      Files.writeString(data.resolve("b.txt"), "b");
      Files.writeString(data.resolve("c.txt"), "c");

      InterceptingFileSystem fs = new InterceptingFileSystem(realFs);
      fs.setBeforeReadAttributes(
          (path, options) -> {
            if (path.toString().equals("/data/b.txt")) {
              Files.deleteIfExists(path);
            }
          });

      List<Path> errorPaths = new ArrayList<>();
      List<Exception> errors = new ArrayList<>();
      FileSystemReader reader =
          new FileSystemReader(
              ImmutableSet.of(fs.getPath("/data")),
              new FileSystemReader.Observer() {
                @Override
                public void unreadableDirectory(Path path) {}

                @Override
                public void directoryListingError(Path path, Exception e) {
                  errorPaths.add(path);
                  errors.add(e);
                }
              });

      Map<String, List<String>> visited = new LinkedHashMap<>();
      reader.start(
          (directory, entries, recursor) -> {
            visited.put(
                directory.toString(), entries.stream().map(e -> e.path.toString()).toList());
            for (FileSystemReader.Entry entry : entries) {
              if (entry.isDirectory()) {
                recursor.recurse(entry.path);
              }
            }
            return null;
          });

      assertThat(errorPaths).containsExactly(fs.getPath("/data"));
      assertThat(errors).hasSize(1);
      assertThat(errors.get(0)).isInstanceOf(NoSuchFileException.class);
      assertThat(errors.get(0).getMessage()).contains("/data/b.txt");
      assertThat(visited.get("/data")).containsExactly("/data/a.txt", "/data/c.txt").inOrder();
    }
  }

  @Test
  public void testUnreadableSubdirectoryReportsAndContinues() throws Exception {
    try (FileSystem realFs = Jimfs.newFileSystem(Configuration.unix())) {
      Path data = realFs.getPath("/data");
      Path sub = data.resolve("sub");
      Files.createDirectories(sub);
      Files.writeString(data.resolve("keep.txt"), "keep");

      InterceptingFileSystem fs = new InterceptingFileSystem(realFs);
      fs.setBeforeCheckAccess(
          (path, modes) -> {
            if (path.toString().equals("/data/sub")) {
              Files.deleteIfExists(path);
            }
          });

      List<Path> unreadable = new ArrayList<>();
      FileSystemReader reader =
          new FileSystemReader(
              ImmutableSet.of(fs.getPath("/data")),
              new FileSystemReader.Observer() {
                @Override
                public void unreadableDirectory(Path path) {
                  unreadable.add(path);
                }

                @Override
                public void directoryListingError(Path path, Exception e) {}
              });

      Map<String, List<String>> visited = new LinkedHashMap<>();
      reader.start(
          (directory, entries, recursor) -> {
            visited.put(
                directory.toString(), entries.stream().map(e -> e.path.toString()).toList());
            for (FileSystemReader.Entry entry : entries) {
              if (entry.isDirectory()) {
                recursor.recurse(entry.path);
              }
            }
            return null;
          });

      assertThat(unreadable).containsExactly(fs.getPath("/data/sub"));
      assertThat(visited.get("/data")).containsExactly("/data/keep.txt", "/data/sub").inOrder();
      assertThat(visited.get("/data/sub")).isEmpty();
    }
  }
}
