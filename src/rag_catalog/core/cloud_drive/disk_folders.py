"""Compare complete mapped subtrees without inferring a move from a shared file."""
from __future__ import annotations

from collections import Counter, defaultdict


def _parents(binding, path):
    while path:
        path = path.rpartition('/')[0]
        yield binding, path


def _child(root, suffix):
    binding, path = root
    return binding, f'{path}/{suffix}' if path else suffix


def _suffix(path, root):
    return path[len(root[1]) + 1:]


class FolderMatches:
    def __init__(self):
        self.missing = set()
        self.present = set()
        self.files = {}
        self.absent = {}
        self.ambiguous = set()

    def inventory(self, binding, folders, original_count):
        if len(folders) != original_count:
            self.ambiguous.add(binding)
        self.present.add((binding, ''))
        self.present.update((binding, key) for key in folders)

    def candidates(self):
        """Shortlist by shape before requesting any disk reads, including empty subdirectories."""
        trees = defaultdict(dict)
        children = defaultdict(set)
        for key in self.missing:
            for parent in _parents(*key):
                if parent in self.missing:
                    children[parent].add(_suffix(key[1], parent))
        for key, identity in self.absent.items():
            for parent in _parents(*key):
                if parent in self.missing:
                    trees[parent][_suffix(key[1], parent)] = identity

        # Anchor each tree at one leaf. This avoids comparing every pair of directories.
        anchors = defaultdict(list)
        for root, files in trees.items():
            if not all(files.values()):
                continue
            suffix = max(files, key=lambda p: files[p][0])
            anchors[suffix.rsplit('/', 1)[-1], files[suffix][0]].append((root, suffix))

        counts = Counter(parent for key in self.present for parent in _parents(*key))
        options = defaultdict(list)
        for key, size in self.files.items():
            counts.update(_parents(*key))
            binding, path = key
            if binding in self.ambiguous:
                continue
            for root, suffix in anchors.get((path.rsplit('/', 1)[-1], size), ()):
                if path == suffix or path.endswith('/' + suffix):
                    target = binding, path[:-len(suffix)].rstrip('/')
                    if target in self.present:
                        options[root].append(target)

        candidates = defaultdict(list)
        for root, targets in options.items():
            files = trees[root]
            for target in targets:
                if counts[target] != len(files) + len(children[root]):
                    continue
                if any(_child(target, p) not in self.present for p in children[root]):
                    continue
                if all(self.files.get(_child(target, p)) == ident[0] for p, ident in files.items()):
                    candidates[root].append({_child(target, p): ident[1] for p, ident in files.items()})
        return candidates

    @staticmethod
    def classify(candidates, digests, counts):
        for options in candidates.values():
            exact = 0
            unresolved = False
            for expected in options:
                if any(k in digests and digests[k] != h for k, h in expected.items()):
                    continue
                if expected.keys() <= digests.keys():
                    exact += 1
                else:
                    unresolved = True
            # A second, unreadable candidate must not turn a tie into a unique match.
            if exact >= 2 or (exact == 1 and not unresolved):
                counts['folder_missing_review'] -= 1
                counts['folder_elsewhere' if exact == 1 else 'folder_multiple_elsewhere'] += 1
