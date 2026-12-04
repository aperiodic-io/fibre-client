"""The codec's C ABI as ctypes calls it: what C allows a host to pass (NULL, a length no
event has) is a defined no-op or refusal, never a crash of the interpreter."""
import ctypes
import unittest

import precog_codec

MAX_EVENT_BYTES = 256 << 20


class Abi(unittest.TestCase):
    # Why: a binding that clears a handle and frees it again, or asks for room it cannot have,
    # must get an answer it can raise on: a NULL dereference or a panic across the ABI kills
    # the whole interpreter, with every other thread's work.
    def test_null_handles_and_impossible_lengths_are_refused(self):
        lib = ctypes.CDLL(precog_codec._codec()._name)
        lib.precog_alloc.argtypes, lib.precog_alloc.restype = [ctypes.c_size_t], ctypes.c_void_p
        lib.precog_free.argtypes, lib.precog_free.restype = [ctypes.c_void_p, ctypes.c_size_t], None
        lib.precog_encoder_free.argtypes, lib.precog_encoder_free.restype = [ctypes.c_void_p], None
        lib.precog_park.argtypes, lib.precog_park.restype = [ctypes.c_void_p], None
        lib.precog_out.argtypes, lib.precog_out.restype = [ctypes.c_void_p], ctypes.c_void_p
        lib.precog_encode.argtypes = [ctypes.c_void_p, ctypes.c_uint64, ctypes.c_char_p, ctypes.c_size_t]
        lib.precog_encode.restype = ctypes.c_ssize_t
        lib.precog_free(None, 0)
        lib.precog_encoder_free(None)
        lib.precog_park(None)
        self.assertIsNone(lib.precog_out(None))
        self.assertEqual(lib.precog_encode(None, 0, b"x", 1), -1)
        for n in (2**64 - 1, 2**63, MAX_EVENT_BYTES + 1):
            self.assertIsNone(lib.precog_alloc(n), n)
        room = lib.precog_alloc(16)
        self.assertTrue(room)
        lib.precog_free(room, 16)


if __name__ == "__main__":
    unittest.main()
