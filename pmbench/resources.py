"""RAM admission without adding an unpinned third-party package."""
import os
from pathlib import Path

def memory_status():
    if os.name=='nt':
        import ctypes
        class Status(ctypes.Structure):
            _fields_=[('length',ctypes.c_ulong),('load',ctypes.c_ulong)]+[(n,ctypes.c_ulonglong) for n in
                ('total','available','total_page','available_page','total_virtual','available_virtual','extended')]
        status=Status();status.length=ctypes.sizeof(status)
        if not ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(status)):raise OSError('RAM query failed')
        total,available=status.total,status.available
    else:
        values={line.split(':')[0]:int(line.split()[1])*1024 for line in Path('/proc/meminfo').read_text().splitlines()}
        total,available=values['MemTotal'],values['MemAvailable']
    return {'total_bytes':total,'available_bytes':available,'fraction_used':1-available/total}
