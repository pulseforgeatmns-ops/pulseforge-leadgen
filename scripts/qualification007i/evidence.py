"""Common fail-closed checks, including under python -O."""
import json
from pathlib import Path
import subprocess

H = 'dc2bdff90f7427b3558848d92c1a8e25204c1c6d'
TREE = '57ef0cd97b0643346f52f8cedf56a4eecdb63c72'
G = 'bd2095568b4159317f451ce87e923132166873e9'
F = 'c7cb233cd488af7c77bc91b30c4aaa09b5c1330b'
R17 = 'f9e7f60e49af84bdca15f56e2f9cd450ebe9da48'
Y = '76b40405babc610b24e658412ac25c291ec02493b05323e254fbf0e01f9b2de3'


def need(condition, message):
    if not condition:
        raise ValueError(message)


def git(directory, *args):
    return subprocess.check_output(['git','-C',str(directory),*args], text=True).strip()


def read_jsonl(path):
    return [json.loads(line) for line in Path(path).read_text().splitlines()]


def frozen(directory, revision):
    need(git(directory,'rev-parse','HEAD') == revision, f'wrong pin {directory}')
    need(not git(directory,'status','--porcelain') and not git(directory,'branch','--show-current'),
         f'checkout must be clean and detached: {directory}')
    if revision == H:
        need(git(directory,'rev-parse','HEAD^{tree}') == TREE, 'wrong H tree')
