"""Review excerpts. Deployment globals, run records and entry points omitted."""

from pathlib import Path

import sys,os,contextlib,hashlib,json

def sub(a,b):
 global source
 assert source.count(a)==1
 source=source.replace(a,b)

def no_net(e,a):
 if e in ('socket.connect','socket.bind','socket.getaddrinfo','socket.sendto','socket.sendmsg'):raise PermissionError('offline')
