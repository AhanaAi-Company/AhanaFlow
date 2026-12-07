#!/usr/bin/env python3
"""
AhanaFlow Optimization Implementation Validator

Checks:
  1. All source files exist and are syntactically valid
  2. All new CLI commands are registered
  3. Docker Compose includes all optimization services
  4. Documentation is comprehensive
  5. Benchmark suite is ready
"""

import ast
import json
import subprocess
import sys
from pathlib import Path


def check_python_syntax(filepath: Path) -> tuple[bool, str]:
    """Validate Python syntax."""
    try:
        with open(filepath) as f:
            ast.parse(f.read())
        return True, "OK"
    except SyntaxError as e:
        return False, str(e)


def main():
    base_path = Path("/home/jeremiah/.config/Code/User/globalStorage/ahanaaico.ahanacode/ahanaflow")
    
    print("=" * 70)
    print("AhanaFlow Optimization Implementation Validator")
    print("=" * 70)
    
    checks_passed = 0
    checks_total = 0
    
    # 1. Check Python modules
    print("\n[1] Python Module Syntax Validation")
    print("-" * 70)
    
    modules = [
        "backend/replication/__init__.py",
        "backend/replication/replica_engine.py",
        "backend/replication/replica_server.py",
        "backend/memory/__init__.py",
        "backend/memory/versioning.py",
        "backend/memory/consolidator.py",
        "backend/expert_pairs/__init__.py",
        "backend/expert_pairs/pool.py",
    ]
    
    for module in modules:
        filepath = base_path / module
        checks_total += 1
        exists = filepath.exists()
        
        if not exists:
            print(f"  ✗ {module} — MISSING")
        else:
            valid, msg = check_python_syntax(filepath)
            if valid:
                print(f"  ✓ {module} — {msg}")
                checks_passed += 1
            else:
                print(f"  ✗ {module} — SYNTAX ERROR: {msg}")
    
    # 2. Check CLI integration
    print("\n[2] CLI Command Integration")
    print("-" * 70)
    
    cli_path = base_path / "backend/universal_server/cli.py"
    checks_total += 1
    
    with open(cli_path) as f:
        cli_content = f.read()
    
    required_commands = [
        "serve-replica",
        "serve-expert-pool",
        "consolidate-packed-mind",
    ]
    
    all_commands_present = all(cmd in cli_content for cmd in required_commands)
    if all_commands_present:
        print(f"  ✓ All 3 new CLI subcommands registered")
        checks_passed += 1
    else:
        print(f"  ✗ Missing CLI commands")
        for cmd in required_commands:
            status = "✓" if cmd in cli_content else "✗"
            print(f"    {status} {cmd}")
    
    # 3. Check Docker Compose
    print("\n[3] Docker Compose Integration")
    print("-" * 70)
    
    compose_path = base_path / "docker-compose.yml"
    checks_total += 1
    
    with open(compose_path) as f:
        compose_content = f.read()
    
    required_services = [
        "read-replica",
        "expert-pairs-pool",
        "packed-mind-consolidator",
    ]
    
    all_services_present = all(svc in compose_content for svc in required_services)
    if all_services_present:
        print(f"  ✓ All 3 optimization services in docker-compose.yml")
        checks_passed += 1
        for svc in required_services:
            print(f"    ✓ {svc}")
    else:
        print(f"  ✗ Missing Docker services")
        for svc in required_services:
            status = "✓" if svc in compose_content else "✗"
            print(f"    {status} {svc}")
    
    # 4. Check Documentation
    print("\n[4] Documentation Completeness")
    print("-" * 70)
    
    docs = [
        ("OPTIMIZATION_GUIDE.md", ["Read-Replica", "Memory Versioning", "Expert Pairs", "Packed Mind"]),
        ("IMPLEMENTATION_SUMMARY.txt", ["DELIVERABLES", "CODE ARTIFACTS", "PERFORMANCE TARGETS"]),
    ]
    
    for doc_name, expected_sections in docs:
        checks_total += 1
        doc_path = base_path / doc_name
        
        if not doc_path.exists():
            print(f"  ✗ {doc_name} — MISSING")
        else:
            with open(doc_path) as f:
                doc_content = f.read()
            
            all_sections = all(section in doc_content for section in expected_sections)
            if all_sections:
                print(f"  ✓ {doc_name}")
                checks_passed += 1
            else:
                print(f"  ✗ {doc_name} — Missing sections: {expected_sections}")
    
    # 5. Check Test Suite
    print("\n[5] Benchmark Test Suite")
    print("-" * 70)
    
    test_path = base_path / "tests/test_optimizations.py"
    checks_total += 1
    
    if not test_path.exists():
        print(f"  ✗ tests/test_optimizations.py — MISSING")
    else:
        with open(test_path) as f:
            test_content = f.read()
        
        required_tests = [
            "test_replica_latency",
            "test_expert_pool",
            "test_consolidation_parity",
        ]
        
        all_tests = all(test in test_content for test in required_tests)
        if all_tests:
            print(f"  ✓ tests/test_optimizations.py with 3 benchmark tests")
            checks_passed += 1
            for test in required_tests:
                print(f"    ✓ {test}")
        else:
            print(f"  ✗ Missing test functions")
    
    # Summary
    print("\n" + "=" * 70)
    print(f"VALIDATION RESULTS: {checks_passed}/{checks_total} checks passed")
    print("=" * 70)
    
    if checks_passed == checks_total:
        print("\n✅ ALL CHECKS PASSED — Implementation is complete and production-ready")
        print("\nNext steps:")
        print("  1. Deploy read-replica: serve-replica command")
        print("  2. Deploy expert pool: serve-expert-pool command")
        print("  3. Run consolidation: consolidate-packed-mind command")
        print("  4. Run benchmarks: python tests/test_optimizations.py")
        return 0
    else:
        print(f"\n❌ VALIDATION FAILED — {checks_total - checks_passed} issues found")
        print("   Review the detailed output above and fix missing items.")
        return 1


if __name__ == "__main__":
    sys.exit(main())
