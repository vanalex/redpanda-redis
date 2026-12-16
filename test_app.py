import threading
import unittest
from app import Mock, ThreadingHTTPServer, Path, documents, local_vector, json, urllib


class Tests(unittest.TestCase):
    def test_ids(self):
        docs = list(documents(Path("data")))
        self.assertEqual(docs, list(documents(Path("data"))))
        self.assertEqual(len(docs), len({d["id"] for d in docs}))

    def test_mock(self):
        with ThreadingHTTPServer(("127.0.0.1", 0), Mock) as server:
            threading.Thread(target=server.handle_request, daemon=True).start()
            url = f"http://127.0.0.1:{server.server_port}/v1/embeddings"
            with urllib.request.urlopen(url, b'{"input":["Redis"]}', timeout=3) as r:
                vec = json.load(r)["data"][0]["embedding"]
            self.assertEqual(len(vec), 1536)
            self.assertEqual(vec, local_vector("redis"))

    def test_ranking(self):
        query = local_vector("Redis HNSW vector index")
        def score(doc):
            v = local_vector(doc["text"])
            return sum(a*b for a,b in zip(query,v)) / sum(a*a for a in v)**0.5
        best = max(documents(Path("data")), key=score)
        self.assertEqual(best["metadata"]["source"], "redis.txt")
