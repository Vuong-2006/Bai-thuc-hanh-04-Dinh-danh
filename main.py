#!/usr/bin/env python3
"""Mô phỏng Hệ thống Quản lý & Định vị Ô tô Kết nối Mạng (Phiên bản 1 tệp duy nhất).

- 4 nút mạng cố định: 3, 9, 17, 25 (vòng Chord 5-bit: 0..31)
- Khởi tạo sẵn 5 ô tô (CAR-01..CAR-05) với địa chỉ truy cập động
- Đầy đủ 5 phương pháp tìm kiếm:
    1. Broadcast / Multicast
    2. Forwarding Pointers
    3. Home-based
    4. DHT – Chord (dựa trên Successor)
    5. Hierarchical (cây thư mục 3 tầng)
- Tích hợp sẵn CLI tương tác, chế độ --demo (Yêu cầu 3), giao diện Web trực quan (--web)
  và kiểm thử tự động (--test). Không cần cài thêm thư viện ngoài.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import threading
import unittest
from dataclasses import asdict, dataclass, field
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, TextIO
from urllib.parse import urlparse


# =============================================================================
# 1. DATA MODELS
# =============================================================================
@dataclass
class Car:
    """Represents a connected vehicle managed across distributed network nodes."""

    car_id: str
    model: str
    home_node: int
    initial_node: int
    current_node: int
    access_address: str
    history: list[int] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class MoveEvent:
    """Records a vehicle handoff from one network node to another."""

    step: int
    car_id: str
    from_node: int
    to_node: int
    old_address: str
    new_address: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class SearchStep:
    """Represents one node contact/hop during a location lookup."""

    hop: int
    node: str
    node_type: str  # "network" | "directory"
    action: str  # "query" | "forward" | "miss" | "found" | "home_hit" | "ascend" | "descend"
    detail: str
    from_node: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class SearchResult:
    """Outcome, hop-by-hop trace, and contact metrics for one lookup method."""

    method_key: str
    method_name: str
    car_id: str
    start_node: int
    found: bool
    target_node: int | None
    access_address: str | None
    contacted_nodes: int
    leaf_nodes_contacted: int
    steps: list[SearchStep] = field(default_factory=list)
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "method_key": self.method_key,
            "method_name": self.method_name,
            "car_id": self.car_id,
            "start_node": self.start_node,
            "found": self.found,
            "target_node": self.target_node,
            "access_address": self.access_address,
            "contacted_nodes": self.contacted_nodes,
            "leaf_nodes_contacted": self.leaf_nodes_contacted,
            "steps": [s.to_dict() for s in self.steps],
            "metadata": self.metadata,
        }


# =============================================================================
# 2. NETWORK STATE MANAGER (4 NODES: 3, 9, 17, 25)
# =============================================================================
NODE_IDS: tuple[int, ...] = (3, 9, 17, 25)
RING_SIZE: int = 32  # 5-bit Chord identifier space (0..31)

MULTICAST_GROUPS: dict[str, tuple[int, ...]] = {
    "A": (3, 9),
    "B": (17, 25),
}

MULTICAST_GROUP_LABELS: dict[str, str] = {
    "A": "Nhóm A – Miền Bắc (3, 9)",
    "B": "Nhóm B – Miền Nam (17, 25)",
}

HIERARCHY_PARENTS: dict[str, str | None] = {
    "R": None,
    "D1": "R",
    "D2": "R",
    "3": "D1",
    "9": "D1",
    "17": "D2",
    "25": "D2",
}

HIERARCHY_CHILDREN: dict[str, tuple[str, ...]] = {
    "R": ("D1", "D2"),
    "D1": ("3", "9"),
    "D2": ("17", "25"),
    "3": (),
    "9": (),
    "17": (),
    "25": (),
}

DEFAULT_CARS: tuple[tuple[str, str, int, int], ...] = (
    ("CAR-01", "VinFast VF8", 3, 3),
    ("CAR-02", "Toyota Camry", 9, 9),
    ("CAR-03", "Hyundai Ioniq 5", 17, 17),
    ("CAR-04", "Honda Civic", 25, 25),
    ("CAR-05", "BMW i4", 17, 3),
)


class ConnectedCarNetwork:
    """Simulates a 4-node connected vehicle network (nodes 3, 9, 17, 25)."""

    def __init__(self) -> None:
        self.nodes: tuple[int, ...] = NODE_IDS
        self.ring_size: int = RING_SIZE
        self.cars: dict[str, Car] = {}
        self.node_cars: dict[int, set[str]] = {n: set() for n in self.nodes}
        self._address_seq: dict[int, int] = {n: 100 for n in self.nodes}
        self.move_log: list[MoveEvent] = []

        # Location structures synchronized on every add/move
        self.forwarding_tables: dict[int, dict[str, int]] = {
            n: {} for n in self.nodes
        }
        self.home_registries: dict[int, dict[str, dict[str, Any]]] = {
            n: {} for n in self.nodes
        }
        self.chord_tables: dict[int, dict[str, dict[str, Any]]] = {
            n: {} for n in self.nodes
        }
        self.hierarchy_records: dict[str, dict[str, str]] = {
            k: {} for k in HIERARCHY_PARENTS
        }

    @classmethod
    def create_default(cls) -> "ConnectedCarNetwork":
        """Create network preloaded with 5 connected vehicles across the 4 nodes."""
        net = cls()
        for car_id, model, start_node, home_node in DEFAULT_CARS:
            net.add_car(car_id, model, start_node, home_node=home_node)
        return net

    # ------------------------------------------------------------------
    # Topology helpers
    # ------------------------------------------------------------------
    def validate_node(self, node_id: int) -> int:
        if node_id not in self.nodes:
            raise ValueError(
                f"Nút mạng {node_id} không hợp lệ. Chỉ chấp nhận: {list(self.nodes)}"
            )
        return node_id

    def _allocate_address(self, node_id: int) -> str:
        self._address_seq[node_id] += 1
        return f"10.0.{node_id}.{self._address_seq[node_id]}"

    def chord_hash(self, car_id: str) -> int:
        """Deterministically hash car_id into the 5-bit Chord ring [0, 31]."""
        digest = hashlib.sha256(car_id.encode("utf-8")).hexdigest()
        return int(digest, 16) % self.ring_size

    def chord_successor(self, key: int) -> int:
        """Return the smallest node ID >= key on the ring, wrapping around to 3."""
        key = key % self.ring_size
        for n in self.nodes:
            if n >= key:
                return n
        return self.nodes[0]

    def next_ring_node(self, node_id: int) -> int:
        """Return the immediate clockwise successor of node_id on the Chord ring."""
        self.validate_node(node_id)
        idx = self.nodes.index(node_id)
        return self.nodes[(idx + 1) % len(self.nodes)]

    def multicast_group_of_node(self, node_id: int) -> str:
        self.validate_node(node_id)
        for group_name, members in MULTICAST_GROUPS.items():
            if node_id in members:
                return group_name
        raise ValueError(f"Không tìm thấy nhóm multicast cho nút {node_id}")

    # ------------------------------------------------------------------
    # Vehicle management & mobility
    # ------------------------------------------------------------------
    def get_car(self, car_id: str) -> Car:
        if car_id not in self.cars:
            raise KeyError(f"Không tìm thấy ô tô có định danh '{car_id}'.")
        return self.cars[car_id]

    def add_car(
        self,
        car_id: str,
        model: str,
        node_id: int,
        home_node: int | None = None,
    ) -> Car:
        clean_id = car_id.strip().upper()
        if not clean_id:
            raise ValueError("Định danh ô tô không được để trống.")
        if clean_id in self.cars:
            raise ValueError(f"Ô tô '{clean_id}' đã tồn tại trong hệ thống.")

        self.validate_node(node_id)
        resolved_home = self.validate_node(
            home_node if home_node is not None else node_id
        )

        address = self._allocate_address(node_id)
        car = Car(
            car_id=clean_id,
            model=model.strip() or "Connected Car",
            home_node=resolved_home,
            initial_node=node_id,
            current_node=node_id,
            access_address=address,
            history=[node_id],
        )
        self.cars[clean_id] = car
        self.node_cars[node_id].add(clean_id)

        # Register in Home-based, Chord DHT, and Hierarchical directory
        self._update_home_registry(car)
        self._update_chord_dht(car)
        self._update_hierarchy(car, old_node=None)
        return car

    def move_car(self, car_id: str, target_node: int) -> MoveEvent:
        """Move a car to target_node, allocate a new access address, and sync all indexes."""
        car = self.get_car(car_id)
        self.validate_node(target_node)
        if target_node == car.current_node:
            raise ValueError(
                f"Ô tô '{car_id}' hiện đã ở nút {target_node}; hãy chọn nút đích khác."
            )

        old_node = car.current_node
        old_address = car.access_address
        new_address = self._allocate_address(target_node)

        # 1. Update node membership & car record
        self.node_cars[old_node].remove(car_id)
        self.node_cars[target_node].add(car_id)
        car.current_node = target_node
        car.access_address = new_address
        car.history.append(target_node)

        # 2. Update Forwarding Pointers (break potential loop if revisiting target_node)
        self.forwarding_tables[old_node][car_id] = target_node
        self.forwarding_tables[target_node].pop(car_id, None)

        # 3. Update Home-based registry
        self._update_home_registry(car)

        # 4. Update Chord DHT entry at responsible node
        self._update_chord_dht(car)

        # 5. Update Hierarchical directory tree (clean old branch, write new branch)
        self._update_hierarchy(car, old_node=old_node)

        event = MoveEvent(
            step=len(self.move_log) + 1,
            car_id=car_id,
            from_node=old_node,
            to_node=target_node,
            old_address=old_address,
            new_address=new_address,
        )
        self.move_log.append(event)
        return event

    # ------------------------------------------------------------------
    # Internal synchronization helpers
    # ------------------------------------------------------------------
    def _update_home_registry(self, car: Car) -> None:
        self.home_registries[car.home_node][car.car_id] = {
            "node_id": car.current_node,
            "address": car.access_address,
        }

    def _update_chord_dht(self, car: Car) -> None:
        key = self.chord_hash(car.car_id)
        owner = self.chord_successor(key)
        self.chord_tables[owner][car.car_id] = {
            "key": key,
            "node_id": car.current_node,
            "address": car.access_address,
        }

    def _update_hierarchy(self, car: Car, old_node: int | None) -> None:
        if old_node is not None:
            curr: str | None = str(old_node)
            while curr is not None:
                self.hierarchy_records[curr].pop(car.car_id, None)
                curr = HIERARCHY_PARENTS[curr]

        leaf = str(car.current_node)
        self.hierarchy_records[leaf][car.car_id] = car.access_address
        child = leaf
        parent = HIERARCHY_PARENTS[child]
        while parent is not None:
            self.hierarchy_records[parent][car.car_id] = child
            child = parent
            parent = HIERARCHY_PARENTS[child]

    # ------------------------------------------------------------------
    # Serialization for Web API & reporting
    # ------------------------------------------------------------------
    def to_dict(self) -> dict[str, Any]:
        cars_out = []
        for car in self.cars.values():
            key = self.chord_hash(car.car_id)
            owner = self.chord_successor(key)
            item = car.to_dict()
            item["chord_key"] = key
            item["chord_owner"] = owner
            item["multicast_group"] = self.multicast_group_of_node(car.current_node)
            cars_out.append(item)

        return {
            "nodes": list(self.nodes),
            "ring_size": self.ring_size,
            "multicast_groups": {
                k: {
                    "members": list(v),
                    "label": MULTICAST_GROUP_LABELS[k],
                }
                for k, v in MULTICAST_GROUPS.items()
            },
            "hierarchy": {
                "parents": HIERARCHY_PARENTS,
                "children": {k: list(v) for k, v in HIERARCHY_CHILDREN.items()},
                "records": {
                    k: dict(v) for k, v in self.hierarchy_records.items()
                },
            },
            "cars": cars_out,
            "node_cars": {
                str(n): sorted(list(cids)) for n, cids in self.node_cars.items()
            },
            "forwarding_tables": {
                str(n): dict(tbl) for n, tbl in self.forwarding_tables.items()
            },
            "home_registries": {
                str(n): dict(reg) for n, reg in self.home_registries.items()
            },
            "chord_tables": {
                str(n): dict(tbl) for n, tbl in self.chord_tables.items()
            },
            "move_log": [e.to_dict() for e in self.move_log],
        }


# =============================================================================
# 3. FIVE DISTRIBUTED LOCATION ALGORITHMS
# =============================================================================
def _ring_order_from(net: ConnectedCarNetwork, start_node: int) -> list[int]:
    idx = net.nodes.index(start_node)
    return list(net.nodes[idx:]) + list(net.nodes[:idx])


def search_broadcast(
    net: ConnectedCarNetwork, car_id: str, start_node: int
) -> SearchResult:
    """1a. Broadcast: query all 4 network nodes across the entire network."""
    net.validate_node(start_node)
    ordered = _ring_order_from(net, start_node)
    steps: list[SearchStep] = []
    found = False
    target_node: int | None = None
    access_address: str | None = None

    for hop, node_id in enumerate(ordered, start=1):
        has_car = car_id in net.node_cars[node_id]
        if has_car:
            found = True
            target_node = node_id
            access_address = net.cars[car_id].access_address
            detail = (
                f"Nút {node_id} nhận gói Broadcast → TÌM THẤY {car_id} "
                f"(địa chỉ {access_address})"
            )
            action = "found"
        else:
            detail = f"Nút {node_id} nhận gói Broadcast → không có {car_id}"
            action = "miss"

        steps.append(
            SearchStep(
                hop=hop,
                node=str(node_id),
                node_type="network",
                action=action,
                detail=detail,
                from_node=None if hop == 1 else str(start_node),
            )
        )

    return SearchResult(
        method_key="broadcast",
        method_name="Broadcast (Toàn mạng)",
        car_id=car_id,
        start_node=start_node,
        found=found,
        target_node=target_node,
        access_address=access_address,
        contacted_nodes=len(ordered),
        leaf_nodes_contacted=len(ordered),
        steps=steps,
        metadata={"scope": "all_nodes", "queried_nodes": ordered},
    )


def search_multicast(
    net: ConnectedCarNetwork,
    car_id: str,
    start_node: int,
    group: str = "target",
) -> SearchResult:
    """1b. Multicast: query a node group (A, B, target zone, or auto local-first fallback)."""
    net.validate_node(start_node)
    normalized = group.strip().lower()

    if normalized == "a":
        group_order = ["A"]
        mode_desc = "Nhóm chỉ định A"
    elif normalized == "b":
        group_order = ["B"]
        mode_desc = "Nhóm chỉ định B"
    elif normalized == "target":
        if car_id in net.cars:
            target_grp = net.multicast_group_of_node(net.cars[car_id].current_node)
            group_order = [target_grp]
            mode_desc = f"Nhóm vùng đăng ký của xe ({target_grp})"
        else:
            local_grp = net.multicast_group_of_node(start_node)
            other_grp = "B" if local_grp == "A" else "A"
            group_order = [local_grp, other_grp]
            mode_desc = "Mở rộng toàn nhóm (xe không tồn tại)"
    elif normalized == "auto":
        local_grp = net.multicast_group_of_node(start_node)
        other_grp = "B" if local_grp == "A" else "A"
        group_order = [local_grp, other_grp]
        mode_desc = f"Ưu tiên nhóm cục bộ ({local_grp}), mở rộng nếu không thấy"
    else:
        raise ValueError("Tham số group chỉ hỗ trợ: 'target', 'auto', 'A', 'B'.")

    steps: list[SearchStep] = []
    found = False
    target_node: int | None = None
    access_address: str | None = None
    queried_groups: list[str] = []

    for grp in group_order:
        queried_groups.append(grp)
        members = list(MULTICAST_GROUPS[grp])
        # Put start_node first if it belongs to this group
        if start_node in members:
            members.remove(start_node)
            members.insert(0, start_node)

        for node_id in members:
            hop = len(steps) + 1
            if car_id in net.node_cars[node_id]:
                found = True
                target_node = node_id
                access_address = net.cars[car_id].access_address
                action = "found"
                detail = (
                    f"[{MULTICAST_GROUP_LABELS[grp]}] Nút {node_id} nhận Multicast "
                    f"→ TÌM THẤY {car_id} ({access_address})"
                )
            else:
                action = "miss"
                detail = (
                    f"[{MULTICAST_GROUP_LABELS[grp]}] Nút {node_id} nhận Multicast "
                    f"→ không có {car_id}"
                )
            steps.append(
                SearchStep(
                    hop=hop,
                    node=str(node_id),
                    node_type="network",
                    action=action,
                    detail=detail,
                    from_node=None if hop == 1 else str(start_node),
                )
            )
        if found:
            break

    return SearchResult(
        method_key="multicast",
        method_name="Multicast (Nhóm nút)",
        car_id=car_id,
        start_node=start_node,
        found=found,
        target_node=target_node,
        access_address=access_address,
        contacted_nodes=len(steps),
        leaf_nodes_contacted=len(steps),
        steps=steps,
        metadata={
            "mode": normalized,
            "mode_desc": mode_desc,
            "queried_groups": queried_groups,
        },
    )


def search_forwarding_pointers(
    net: ConnectedCarNetwork, car_id: str, start_node: int
) -> SearchResult:
    """2. Forwarding Pointers: follow chain of forwarding pointers from node to node."""
    net.validate_node(start_node)
    steps: list[SearchStep] = []
    visited: set[int] = set()
    prev_node: int | None = None
    curr = start_node

    # If start_node has neither the car nor a pointer, resolve initial anchor if car exists
    if (
        car_id not in net.node_cars[curr]
        and car_id not in net.forwarding_tables[curr]
    ):
        steps.append(
            SearchStep(
                hop=1,
                node=str(curr),
                node_type="network",
                action="miss",
                detail=(
                    f"Nút {curr} không giữ {car_id} và không có con trỏ chuyển tiếp"
                ),
                from_node=None,
            )
        )
        visited.add(curr)
        if car_id not in net.cars or net.cars[car_id].initial_node == curr:
            return SearchResult(
                method_key="forwarding",
                method_name="Forwarding Pointers",
                car_id=car_id,
                start_node=start_node,
                found=False,
                target_node=None,
                access_address=None,
                contacted_nodes=len(steps),
                leaf_nodes_contacted=len(steps),
                steps=steps,
                metadata={"chain_length": 0},
            )
        prev_node = curr
        curr = net.cars[car_id].initial_node

    chain_hops = 0
    while curr not in visited:
        visited.add(curr)
        hop = len(steps) + 1

        if car_id in net.node_cars[curr]:
            addr = net.cars[car_id].access_address
            steps.append(
                SearchStep(
                    hop=hop,
                    node=str(curr),
                    node_type="network",
                    action="found",
                    detail=f"Nút {curr} đang trực tiếp quản lý {car_id} → địa chỉ {addr}",
                    from_node=None if prev_node is None else str(prev_node),
                )
            )
            return SearchResult(
                method_key="forwarding",
                method_name="Forwarding Pointers",
                car_id=car_id,
                start_node=start_node,
                found=True,
                target_node=curr,
                access_address=addr,
                contacted_nodes=len(steps),
                leaf_nodes_contacted=len(steps),
                steps=steps,
                metadata={"chain_length": chain_hops},
            )

        next_node = net.forwarding_tables[curr].get(car_id)
        if next_node is None:
            steps.append(
                SearchStep(
                    hop=hop,
                    node=str(curr),
                    node_type="network",
                    action="miss",
                    detail=f"Nút {curr} không có con trỏ tiếp theo cho {car_id} → chuỗi bị đứt",
                    from_node=None if prev_node is None else str(prev_node),
                )
            )
            break

        chain_hops += 1
        steps.append(
            SearchStep(
                hop=hop,
                node=str(curr),
                node_type="network",
                action="forward",
                detail=f"Nút {curr} có con trỏ chuyển tiếp {car_id} → chuyển tới nút {next_node}",
                from_node=None if prev_node is None else str(prev_node),
            )
        )
        prev_node = curr
        curr = next_node

    return SearchResult(
        method_key="forwarding",
        method_name="Forwarding Pointers",
        car_id=car_id,
        start_node=start_node,
        found=False,
        target_node=None,
        access_address=None,
        contacted_nodes=len(steps),
        leaf_nodes_contacted=len(steps),
        steps=steps,
        metadata={"chain_length": chain_hops},
    )


def search_home_based(
    net: ConnectedCarNetwork, car_id: str, start_node: int
) -> SearchResult:
    """3. Home-based: resolve current care-of location via the vehicle's Home Node."""
    net.validate_node(start_node)
    steps: list[SearchStep] = []

    if car_id not in net.cars:
        steps.append(
            SearchStep(
                hop=1,
                node=str(start_node),
                node_type="network",
                action="miss",
                detail=f"Nút {start_node} không tìm thấy Home Agent đăng ký cho {car_id}",
                from_node=None,
            )
        )
        return SearchResult(
            method_key="home_based",
            method_name="Home-based",
            car_id=car_id,
            start_node=start_node,
            found=False,
            target_node=None,
            access_address=None,
            contacted_nodes=1,
            leaf_nodes_contacted=1,
            steps=steps,
            metadata={"home_node": None},
        )

    car = net.cars[car_id]
    home_node = car.home_node
    record = net.home_registries[home_node].get(car_id)
    prev_node: int | None = None

    if start_node != home_node:
        steps.append(
            SearchStep(
                hop=1,
                node=str(start_node),
                node_type="network",
                action="query",
                detail=(
                    f"Nút {start_node} gửi yêu cầu định vị {car_id} tới Home Node {home_node}"
                ),
                from_node=None,
            )
        )
        prev_node = start_node

    if record is None:
        steps.append(
            SearchStep(
                hop=len(steps) + 1,
                node=str(home_node),
                node_type="network",
                action="miss",
                detail=f"Home Node {home_node} không có bản ghi cho {car_id}",
                from_node=None if prev_node is None else str(prev_node),
            )
        )
        return SearchResult(
            method_key="home_based",
            method_name="Home-based",
            car_id=car_id,
            start_node=start_node,
            found=False,
            target_node=None,
            access_address=None,
            contacted_nodes=len(steps),
            leaf_nodes_contacted=len(steps),
            steps=steps,
            metadata={"home_node": home_node},
        )

    care_of_node = record["node_id"]
    care_of_addr = record["address"]

    if care_of_node == home_node:
        steps.append(
            SearchStep(
                hop=len(steps) + 1,
                node=str(home_node),
                node_type="network",
                action="found",
                detail=(
                    f"Home Node {home_node} xác nhận {car_id} đang ở ngay nút gốc "
                    f"→ địa chỉ {care_of_addr}"
                ),
                from_node=None if prev_node is None else str(prev_node),
            )
        )
    else:
        steps.append(
            SearchStep(
                hop=len(steps) + 1,
                node=str(home_node),
                node_type="network",
                action="home_hit",
                detail=(
                    f"Home Node {home_node} tra bảng Care-of → {car_id} đang ở nút "
                    f"{care_of_node} ({care_of_addr})"
                ),
                from_node=None if prev_node is None else str(prev_node),
            )
        )
        if care_of_node != start_node:
            steps.append(
                SearchStep(
                    hop=len(steps) + 1,
                    node=str(care_of_node),
                    node_type="network",
                    action="found",
                    detail=(
                        f"Liên hệ nút hiện tại {care_of_node} → kết nối thành công tới "
                        f"{car_id} tại {care_of_addr}"
                    ),
                    from_node=str(home_node),
                )
            )
        else:
            steps[-1].action = "found"

    return SearchResult(
        method_key="home_based",
        method_name="Home-based",
        car_id=car_id,
        start_node=start_node,
        found=True,
        target_node=care_of_node,
        access_address=care_of_addr,
        contacted_nodes=len(steps),
        leaf_nodes_contacted=len(steps),
        steps=steps,
        metadata={"home_node": home_node, "care_of_node": care_of_node},
    )


def search_chord(
    net: ConnectedCarNetwork, car_id: str, start_node: int
) -> SearchResult:
    """4. DHT – Chord: hash car_id to key in [0..31] and walk Successor pointers."""
    net.validate_node(start_node)
    key = net.chord_hash(car_id)
    responsible = net.chord_successor(key)

    steps: list[SearchStep] = []
    curr = start_node
    prev_node: int | None = None

    while True:
        hop = len(steps) + 1
        if curr == responsible:
            entry = net.chord_tables[curr].get(car_id)
            if entry is not None:
                steps.append(
                    SearchStep(
                        hop=hop,
                        node=str(curr),
                        node_type="network",
                        action="found",
                        detail=(
                            f"Nút {curr} = successor(k={key}) quản lý khóa → "
                            f"trả về nút {entry['node_id']} ({entry['address']})"
                        ),
                        from_node=None if prev_node is None else str(prev_node),
                    )
                )
                return SearchResult(
                    method_key="chord",
                    method_name="DHT – Chord (Successor)",
                    car_id=car_id,
                    start_node=start_node,
                    found=True,
                    target_node=entry["node_id"],
                    access_address=entry["address"],
                    contacted_nodes=len(steps),
                    leaf_nodes_contacted=len(steps),
                    steps=steps,
                    metadata={
                        "hash_key": key,
                        "ring_size": net.ring_size,
                        "responsible_node": responsible,
                    },
                )
            else:
                steps.append(
                    SearchStep(
                        hop=hop,
                        node=str(curr),
                        node_type="network",
                        action="miss",
                        detail=(
                            f"Nút {curr} = successor(k={key}) nhưng không có bản ghi cho {car_id}"
                        ),
                        from_node=None if prev_node is None else str(prev_node),
                    )
                )
                return SearchResult(
                    method_key="chord",
                    method_name="DHT – Chord (Successor)",
                    car_id=car_id,
                    start_node=start_node,
                    found=False,
                    target_node=None,
                    access_address=None,
                    contacted_nodes=len(steps),
                    leaf_nodes_contacted=len(steps),
                    steps=steps,
                    metadata={
                        "hash_key": key,
                        "ring_size": net.ring_size,
                        "responsible_node": responsible,
                    },
                )

        nxt = net.next_ring_node(curr)
        steps.append(
            SearchStep(
                hop=hop,
                node=str(curr),
                node_type="network",
                action="forward",
                detail=(
                    f"Nút {curr} không quản lý khóa k={key} → chuyển theo Successor sang nút {nxt}"
                ),
                from_node=None if prev_node is None else str(prev_node),
            )
        )
        prev_node = curr
        curr = nxt


def search_hierarchical(
    net: ConnectedCarNetwork, car_id: str, start_node: int
) -> SearchResult:
    """5. Hierarchical: ascend directory tree to LCA with record, then descend to leaf."""
    net.validate_node(start_node)
    steps: list[SearchStep] = []
    curr: str | None = str(start_node)
    prev: str | None = None
    found_branch: str | None = None

    # Phase 1: Ascend until finding a directory node (or leaf) storing car_id
    while curr is not None:
        is_leaf = curr in {"3", "9", "17", "25"}
        node_type = "network" if is_leaf else "directory"
        hop = len(steps) + 1

        if car_id in net.hierarchy_records[curr]:
            if is_leaf:
                addr = net.hierarchy_records[curr][car_id]
                steps.append(
                    SearchStep(
                        hop=hop,
                        node=curr,
                        node_type=node_type,
                        action="found",
                        detail=f"Nút lá {curr} đang trực tiếp giữ {car_id} → địa chỉ {addr}",
                        from_node=prev,
                    )
                )
                return SearchResult(
                    method_key="hierarchical",
                    method_name="Hierarchical (Phân cấp)",
                    car_id=car_id,
                    start_node=start_node,
                    found=True,
                    target_node=int(curr),
                    access_address=addr,
                    contacted_nodes=len(steps),
                    leaf_nodes_contacted=sum(
                        1 for s in steps if s.node_type == "network"
                    ),
                    steps=steps,
                    metadata={"lca_node": curr, "directory_nodes_contacted": 0},
                )
            child_target = net.hierarchy_records[curr][car_id]
            steps.append(
                SearchStep(
                    hop=hop,
                    node=curr,
                    node_type=node_type,
                    action="descend",
                    detail=(
                        f"Nút thư mục {curr} có bản ghi {car_id} → đi xuống nhánh con {child_target}"
                    ),
                    from_node=prev,
                )
            )
            found_branch = curr
            prev = curr
            curr = child_target
            break

        parent = HIERARCHY_PARENTS[curr]
        if parent is not None:
            steps.append(
                SearchStep(
                    hop=hop,
                    node=curr,
                    node_type=node_type,
                    action="ascend",
                    detail=(
                        f"Nút {curr} không có {car_id} → truy vấn ngược lên nút cha {parent}"
                    ),
                    from_node=prev,
                )
            )
        else:
            steps.append(
                SearchStep(
                    hop=hop,
                    node=curr,
                    node_type=node_type,
                    action="miss",
                    detail=f"Nút gốc {curr} không có bản ghi {car_id} → không tồn tại trong hệ thống",
                    from_node=prev,
                )
            )
        prev = curr
        curr = parent

    if found_branch is None:
        return SearchResult(
            method_key="hierarchical",
            method_name="Hierarchical (Phân cấp)",
            car_id=car_id,
            start_node=start_node,
            found=False,
            target_node=None,
            access_address=None,
            contacted_nodes=len(steps),
            leaf_nodes_contacted=sum(1 for s in steps if s.node_type == "network"),
            steps=steps,
            metadata={
                "lca_node": None,
                "directory_nodes_contacted": sum(
                    1 for s in steps if s.node_type == "directory"
                ),
            },
        )

    # Phase 2: Descend down child pointers until reaching the leaf node
    while curr is not None:
        is_leaf = curr in {"3", "9", "17", "25"}
        node_type = "network" if is_leaf else "directory"
        hop = len(steps) + 1

        if is_leaf:
            addr = net.hierarchy_records[curr][car_id]
            steps.append(
                SearchStep(
                    hop=hop,
                    node=curr,
                    node_type=node_type,
                    action="found",
                    detail=f"Nút lá {curr} xác nhận {car_id} → địa chỉ truy cập {addr}",
                    from_node=prev,
                )
            )
            return SearchResult(
                method_key="hierarchical",
                method_name="Hierarchical (Phân cấp)",
                car_id=car_id,
                start_node=start_node,
                found=True,
                target_node=int(curr),
                access_address=addr,
                contacted_nodes=len(steps),
                leaf_nodes_contacted=sum(
                    1 for s in steps if s.node_type == "network"
                ),
                steps=steps,
                metadata={
                    "lca_node": found_branch,
                    "directory_nodes_contacted": sum(
                        1 for s in steps if s.node_type == "directory"
                    ),
                },
            )

        next_child = net.hierarchy_records[curr][car_id]
        steps.append(
            SearchStep(
                hop=hop,
                node=curr,
                node_type=node_type,
                action="descend",
                detail=f"Nút thư mục {curr} định hướng {car_id} xuống nhánh con {next_child}",
                from_node=prev,
            )
        )
        prev = curr
        curr = next_child

    # Defensive fallback (unreachable for consistent tree)
    return SearchResult(
        method_key="hierarchical",
        method_name="Hierarchical (Phân cấp)",
        car_id=car_id,
        start_node=start_node,
        found=False,
        target_node=None,
        access_address=None,
        contacted_nodes=len(steps),
        leaf_nodes_contacted=sum(1 for s in steps if s.node_type == "network"),
        steps=steps,
        metadata={"lca_node": found_branch},
    )


def search_by_method(
    net: ConnectedCarNetwork,
    method: str,
    car_id: str,
    start_node: int,
    group: str = "target",
) -> SearchResult:
    """Dispatch lookup by canonical method key."""
    key = method.strip().lower()
    if key == "broadcast":
        return search_broadcast(net, car_id, start_node)
    if key == "multicast":
        return search_multicast(net, car_id, start_node, group=group)
    if key == "forwarding":
        return search_forwarding_pointers(net, car_id, start_node)
    if key == "home_based":
        return search_home_based(net, car_id, start_node)
    if key == "chord":
        return search_chord(net, car_id, start_node)
    if key == "hierarchical":
        return search_hierarchical(net, car_id, start_node)
    raise ValueError(
        f"Phương pháp '{method}' không hợp lệ. Chọn: broadcast, multicast, forwarding, home_based, chord, hierarchical."
    )


def compare_all_methods(
    net: ConnectedCarNetwork,
    car_id: str,
    start_node: int,
    multicast_group: str = "target",
) -> list[SearchResult]:
    """Run all location methods for car_id from start_node and return ordered results."""
    return [
        search_broadcast(net, car_id, start_node),
        search_multicast(net, car_id, start_node, group=multicast_group),
        search_forwarding_pointers(net, car_id, start_node),
        search_home_based(net, car_id, start_node),
        search_chord(net, car_id, start_node),
        search_hierarchical(net, car_id, start_node),
    ]


# =============================================================================
# 4. REQUIREMENT 3 EXPERIMENT RUNNER (CAR-01: 3 -> 9 -> 17 -> 25)
# =============================================================================
def run_requirement3_experiment(
    car_id: str = "CAR-01",
    route: tuple[int, ...] = (9, 17, 25),
    start_node: int = 3,
    locality_start_node: int = 17,
) -> dict[str, Any]:
    """Run the standard Requirement 3 mobility & comparison experiment.

    Moves `car_id` sequentially across `route` (default 3 -> 9 -> 17 -> 25),
    then runs all lookup methods from `start_node` (cross-cluster / home origin)
    and `locality_start_node` (same-cluster origin) for full comparison.
    """
    net = ConnectedCarNetwork.create_default()
    initial_car = net.get_car(car_id)
    full_route = [initial_car.current_node]
    initial_address = initial_car.access_address

    moves = []
    for target in route:
        ev = net.move_car(car_id, target)
        moves.append(ev.to_dict())
        full_route.append(target)

    final_car = net.get_car(car_id)
    primary_results = [
        r.to_dict() for r in compare_all_methods(net, car_id, start_node=start_node)
    ]
    locality_results = [
        r.to_dict()
        for r in compare_all_methods(net, car_id, start_node=locality_start_node)
    ]

    return {
        "car_id": car_id,
        "car_model": final_car.model,
        "home_node": final_car.home_node,
        "initial_address": initial_address,
        "final_node": final_car.current_node,
        "final_address": final_car.access_address,
        "route": full_route,
        "moves": moves,
        "start_node": start_node,
        "locality_start_node": locality_start_node,
        "chord_key": net.chord_hash(car_id),
        "chord_owner": net.chord_successor(net.chord_hash(car_id)),
        "results": primary_results,
        "locality_results": locality_results,
        "network_state": net.to_dict(),
    }


# =============================================================================
# 5. INTERACTIVE & DEMO CLI
# =============================================================================
METHOD_CHOICES: list[tuple[str, str]] = [
    ("broadcast", "Broadcast (Toàn mạng)"),
    ("multicast", "Multicast (Nhóm nút)"),
    ("forwarding", "Forwarding Pointers"),
    ("home_based", "Home-based"),
    ("chord", "DHT – Chord (Successor)"),
    ("hierarchical", "Hierarchical (Phân cấp)"),
]


def ensure_utf8_console() -> None:
    """Safely switch stdout/stderr to UTF-8 on Windows consoles."""
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if callable(reconfigure):
            try:
                reconfigure(encoding="utf-8", errors="replace")
            except Exception:
                pass


def format_cars_table(net: ConnectedCarNetwork) -> str:
    lines = [
        "=" * 94,
        f"{'Mã xe':<10} {'Mẫu xe':<18} {'Home':<6} {'Hiện tại':<10} "
        f"{'Địa chỉ truy cập':<16} {'Chord k→nút':<13} {'Lộ trình'}",
        "-" * 94,
    ]
    for car in net.cars.values():
        key = net.chord_hash(car.car_id)
        owner = net.chord_successor(key)
        path_str = " -> ".join(str(n) for n in car.history)
        lines.append(
            f"{car.car_id:<10} {car.model:<18} {car.home_node:<6} {car.current_node:<10} "
            f"{car.access_address:<16} {f'k={key:02d} -> {owner}':<13} {path_str}"
        )
    lines.append("=" * 94)
    return "\n".join(lines)


def format_search_trace(result: dict[str, Any]) -> str:
    status = "TÌM THẤY" if result["found"] else "KHÔNG TÌM THẤY"
    addr = result["access_address"] or "N/A"
    target = result["target_node"] if result["target_node"] is not None else "N/A"
    path = " -> ".join(s["node"] for s in result["steps"])
    lines = [
        f"\n[{result['method_name']}] {status} | Nút đích: {target} | "
        f"Địa chỉ: {addr} | Số nút liên hệ: {result['contacted_nodes']}",
        f"  Lộ trình: {path}",
    ]
    if result["method_key"] == "chord":
        meta = result["metadata"]
        lines.append(
            f"  Chord: h({result['car_id']}) = {meta['hash_key']} (mod {meta['ring_size']}) "
            f"-> nút quản lý khóa = {meta['responsible_node']}"
        )
    elif result["method_key"] == "hierarchical":
        meta = result["metadata"]
        lines.append(
            f"  Phân cấp: {result['contacted_nodes']} nút cây "
            f"({result['leaf_nodes_contacted']} nút mạng lá + "
            f"{meta.get('directory_nodes_contacted', 0)} nút thư mục)"
        )
    for step in result["steps"]:
        lines.append(f"    Bước {step['hop']}: [{step['node']}] {step['detail']}")
    return "\n".join(lines)


def format_comparison_table(results: list[dict[str, Any]]) -> str:
    lines = [
        "=" * 96,
        f"{'Phương pháp':<26} {'Kết quả':<12} {'Nút đích':<10} "
        f"{'Số nút liên hệ':<16} {'Lộ trình tìm kiếm'}",
        "-" * 96,
    ]
    for r in results:
        status = "Tìm thấy" if r["found"] else "Không thấy"
        target = str(r["target_node"]) if r["target_node"] is not None else "-"
        path = " -> ".join(s["node"] for s in r["steps"])
        extra = ""
        if r["method_key"] == "hierarchical":
            extra = f" ({r['leaf_nodes_contacted']} lá)"
        count_str = f"{r['contacted_nodes']}{extra}"
        lines.append(
            f"{r['method_name']:<26} {status:<12} {target:<10} "
            f"{count_str:<16} {path}"
        )
    lines.append("=" * 96)
    return "\n".join(lines)


def format_experiment_report(report: dict[str, Any]) -> str:
    route_str = " -> ".join(str(n) for n in report["route"])
    lines = [
        "#" * 96,
        "MÔ PHỎNG HỆ THỐNG QUẢN LÝ Ô TÔ KẾT NỐI MẠNG — THỰC NGHIỆM YÊU CẦU 3",
        f"Mạng 4 nút: {list(NODE_IDS)} | Vòng Chord: 0..31 | Nhóm Multicast: "
        f"{MULTICAST_GROUP_LABELS['A']} & {MULTICAST_GROUP_LABELS['B']}",
        "#" * 96,
        f"\n1. QUÁ TRÌNH DI CHUYỂN Ô TÔ {report['car_id']} ({report['car_model']}):",
        f"   Lộ trình di chuyển: {route_str} (Home Node: {report['home_node']})",
        f"   Địa chỉ ban đầu   : {report['initial_address']}",
    ]
    for ev in report["moves"]:
        lines.append(
            f"   - Chặng {ev['step']}: Nút {ev['from_node']} -> Nút {ev['to_node']} | "
            f"Cập nhật địa chỉ: {ev['old_address']} -> {ev['new_address']}"
        )
    lines.append(
        f"   => Vị trí hiện tại: Nút {report['final_node']} | "
        f"Địa chỉ truy cập: {report['final_address']}"
    )

    lines.append(
        f"\n2. CHI TIẾT QUÁ TRÌNH TÌM KIẾM TỪ NÚT KHỞI PHÁT {report['start_node']} "
        "(Kịch bản chính — Nút gốc / Khác cụm):"
    )
    for res in report["results"]:
        lines.append(format_search_trace(res))

    lines.append(
        f"\n3. BẢNG SO SÁNH SỐ NÚT LIÊN HỆ (Nút khởi phát {report['start_node']}):"
    )
    lines.append(format_comparison_table(report["results"]))

    lines.append(
        f"\n4. SO SÁNH TÍNH CỤC BỘ (Nút khởi phát {report['locality_start_node']} "
        f"— Cùng cụm D2 với nút đích {report['final_node']}):"
    )
    lines.append(format_comparison_table(report["locality_results"]))
    return "\n".join(lines)


def run_demo_cli(stream: TextIO | None = None) -> dict[str, Any]:
    """Execute Requirement 3 experiment and write formatted report to stream."""
    out = stream or sys.stdout
    report = run_requirement3_experiment()
    print(format_experiment_report(report), file=out)
    return report


def _prompt_node(prompt: str) -> int:
    raw = input(f"{prompt} {list(NODE_IDS)}: ").strip()
    return int(raw)


def run_interactive_cli() -> None:
    """Launch an interactive Vietnamese terminal menu."""
    ensure_utf8_console()
    net = ConnectedCarNetwork.create_default()

    while True:
        print("\n" + "=" * 72)
        print("HỆ THỐNG MÔ PHỎNG ĐỊNH VỊ Ô TÔ KẾT NỐI MẠNG (NÚT 3, 9, 17, 25)")
        print("=" * 72)
        print("1. Xem danh sách ô tô & trạng thái các nút mạng")
        print("2. Thêm ô tô mới")
        print("3. Di chuyển ô tô sang nút mạng khác")
        print("4. Tìm kiếm ô tô theo 1 phương pháp")
        print("5. So sánh cả 5 phương pháp cho 1 ô tô")
        print("6. Chạy kịch bản Thực nghiệm Yêu cầu 3 (CAR-01: 3 -> 9 -> 17 -> 25)")
        print("7. Đặt lại dữ liệu mặc định")
        print("0. Thoát")
        choice = input("Chọn chức năng [0-7]: ").strip()

        try:
            if choice == "1":
                print(format_cars_table(net))
            elif choice == "2":
                cid = input("Mã ô tô mới (vd CAR-06): ").strip().upper()
                model = input("Mẫu xe (vd Mazda CX-5): ").strip()
                node_id = _prompt_node("Nút mạng ban đầu")
                home_raw = input(
                    f"Home Node (Enter để lấy nút {node_id}): "
                ).strip()
                home_id = int(home_raw) if home_raw else node_id
                car = net.add_car(cid, model, node_id, home_node=home_id)
                print(
                    f"Đã thêm {car.car_id} tại nút {car.current_node} "
                    f"(địa chỉ {car.access_address})."
                )
            elif choice == "3":
                print(format_cars_table(net))
                cid = input("Nhập mã ô tô cần di chuyển (vd CAR-01): ").strip().upper()
                target = _prompt_node("Nhập nút mạng đích")
                ev = net.move_car(cid, target)
                print(
                    f"Di chuyển thành công: {ev.car_id} | Nút {ev.from_node} -> {ev.to_node} | "
                    f"Địa chỉ: {ev.old_address} -> {ev.new_address}"
                )
            elif choice == "4":
                cid = input("Mã ô tô cần tìm (vd CAR-01): ").strip().upper()
                start = _prompt_node("Nút khởi phát tìm kiếm")
                for idx, (_, label) in enumerate(METHOD_CHOICES, start=1):
                    print(f"  {idx}. {label}")
                m_idx = int(input("Chọn phương pháp [1-6]: ").strip()) - 1
                method_key = METHOD_CHOICES[m_idx][0]
                group = "target"
                if method_key == "multicast":
                    group = (
                        input("Chọn nhóm Multicast [target/auto/A/B] (mặc định target): ")
                        .strip()
                        or "target"
                    )
                res = search_by_method(net, method_key, cid, start, group=group)
                print(format_search_trace(res.to_dict()))
            elif choice == "5":
                cid = input("Mã ô tô cần so sánh (vd CAR-01): ").strip().upper()
                start = _prompt_node("Nút khởi phát tìm kiếm")
                results = [r.to_dict() for r in compare_all_methods(net, cid, start)]
                for r in results:
                    print(format_search_trace(r))
                print("\nBẢNG TỔNG HỢP SO SÁNH:")
                print(format_comparison_table(results))
            elif choice == "6":
                run_demo_cli()
            elif choice == "7":
                net = ConnectedCarNetwork.create_default()
                print("Đã khôi phục dữ liệu mặc định (5 ô tô trên 4 nút 3, 9, 17, 25).")
            elif choice == "0":
                print("Tạm biệt!")
                break
            else:
                print("Lựa chọn không hợp lệ, vui lòng nhập số từ 0 đến 7.")
        except (ValueError, KeyError, IndexError) as exc:
            print(f"[Lỗi] {exc}")


# =============================================================================
# 6. EMBEDDED WEB UI ASSETS & LOCAL HTTP SERVER (ZERO EXTERNAL FILES)
# =============================================================================
WEB_INDEX_HTML: str = '<!DOCTYPE html>\n<html lang="vi">\n<head>\n  <meta charset="UTF-8" />\n  <meta name="viewport" content="width=device-width, initial-scale=1.0" />\n  <title>Connected Car Locator — Mô phỏng Định vị Ô tô Hệ phân tán</title>\n  <link rel="preconnect" href="https://fonts.googleapis.com" />\n  <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin />\n  <link\n    href="https://fonts.googleapis.com/css2?family=Fira+Code:wght@400;500;600;700&family=Fira+Sans:wght@400;500;600;700&display=swap"\n    rel="stylesheet"\n  />\n  <link rel="stylesheet" href="/styles.css" />\n</head>\n<body>\n  <div class="app-shell">\n    <!-- Top Header -->\n    <header class="topbar">\n      <div class="topbar-brand">\n        <div class="brand-mark" aria-hidden="true">\n          <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">\n            <circle cx="12" cy="12" r="9"></circle>\n            <circle cx="12" cy="3" r="2" fill="currentColor"></circle>\n            <circle cx="21" cy="12" r="2" fill="currentColor"></circle>\n            <circle cx="12" cy="21" r="2" fill="currentColor"></circle>\n            <circle cx="3" cy="12" r="2" fill="currentColor"></circle>\n            <path d="M12 7v5l3 2"></path>\n          </svg>\n        </div>\n        <div>\n          <h1 class="brand-title">Connected Car Locator</h1>\n          <p class="brand-subtitle">Mô phỏng hệ thống định vị ô tô kết nối mạng · 4 Nút (3, 9, 17, 25)</p>\n        </div>\n      </div>\n\n      <div class="topbar-actions">\n        <span class="status-pill" id="network-status-pill">\n          <span class="status-dot" aria-hidden="true"></span>\n          <span id="status-summary">4 nút · 5 ô tô</span>\n        </span>\n        <button type="button" class="btn btn-accent" id="btn-run-demo">\n          <svg class="icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true">\n            <polygon points="5 3 19 12 5 21 5 3"></polygon>\n          </svg>\n          <span>Chạy Thực nghiệm YC3 (3→9→17→25)</span>\n        </button>\n        <button type="button" class="btn btn-secondary" id="btn-reset">\n          <svg class="icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true">\n            <path d="M3 12a9 9 0 1 0 3-6.7L3 8"></path>\n            <path d="M3 3v5h5"></path>\n          </svg>\n          <span>Đặt lại</span>\n        </button>\n      </div>\n    </header>\n\n    <!-- Notification Banner -->\n    <div id="toast-banner" class="toast-banner" role="status" aria-live="polite" hidden></div>\n\n    <!-- Main Workspace -->\n    <main class="workspace">\n      <!-- Left Control Rail -->\n      <aside class="control-rail" aria-label="Bảng điều khiển mô phỏng">\n        <!-- Panel 1: Vehicle Management & Mobility -->\n        <section class="panel">\n          <div class="panel-header">\n            <h2 class="panel-title">\n              <svg class="icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true">\n                <path d="M5 17h14v-5l-2-5H7L5 12v5z"></path>\n                <circle cx="7.5" cy="17.5" r="1.5"></circle>\n                <circle cx="16.5" cy="17.5" r="1.5"></circle>\n              </svg>\n              <span>Quản lý &amp; Di chuyển Ô tô</span>\n            </h2>\n            <button type="button" class="btn-link" id="btn-toggle-add" aria-expanded="false" aria-controls="add-car-form">\n              + Thêm xe\n            </button>\n          </div>\n\n          <!-- Collapsible Add Car Form -->\n          <form id="add-car-form" class="subform" hidden>\n            <div class="form-row">\n              <div class="field">\n                <label for="new-car-id">Mã ô tô</label>\n                <input id="new-car-id" name="car_id" type="text" placeholder="CAR-06" required maxlength="16" />\n              </div>\n              <div class="field">\n                <label for="new-car-model">Mẫu xe</label>\n                <input id="new-car-model" name="model" type="text" placeholder="Mazda CX-5" required maxlength="32" />\n              </div>\n            </div>\n            <div class="form-row">\n              <div class="field">\n                <label for="new-car-node">Nút hiện tại</label>\n                <select id="new-car-node" name="node_id">\n                  <option value="3">Nút 3</option>\n                  <option value="9">Nút 9</option>\n                  <option value="17">Nút 17</option>\n                  <option value="25">Nút 25</option>\n                </select>\n              </div>\n              <div class="field">\n                <label for="new-car-home">Home Node</label>\n                <select id="new-car-home" name="home_node">\n                  <option value="3">Nút 3</option>\n                  <option value="9">Nút 9</option>\n                  <option value="17">Nút 17</option>\n                  <option value="25">Nút 25</option>\n                </select>\n              </div>\n            </div>\n            <button type="submit" class="btn btn-secondary btn-full">Thêm vào mạng</button>\n          </form>\n\n          <!-- Fleet List -->\n          <div class="car-list" id="car-list" role="listbox" aria-label="Danh sách ô tô"></div>\n\n          <!-- Quick Move Buttons -->\n          <div class="move-box">\n            <div class="move-box-label">\n              <span>Di chuyển <strong class="mono" id="selected-car-label">CAR-01</strong> sang nút:</span>\n            </div>\n            <div class="node-btn-grid" id="move-node-buttons">\n              <button type="button" class="node-btn" data-move-node="3">Nút 3</button>\n              <button type="button" class="node-btn" data-move-node="9">Nút 9</button>\n              <button type="button" class="node-btn" data-move-node="17">Nút 17</button>\n              <button type="button" class="node-btn" data-move-node="25">Nút 25</button>\n            </div>\n          </div>\n        </section>\n\n        <!-- Panel 2: Search & Comparison Controls -->\n        <section class="panel">\n          <div class="panel-header">\n            <h2 class="panel-title">\n              <svg class="icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true">\n                <circle cx="11" cy="11" r="8"></circle>\n                <line x1="21" y1="21" x2="16.65" y2="16.65"></line>\n              </svg>\n              <span>Truy vấn Định vị (5 Phương pháp)</span>\n            </h2>\n          </div>\n\n          <div class="field">\n            <label for="search-car-select">Ô tô cần tìm</label>\n            <select id="search-car-select"></select>\n          </div>\n\n          <div class="form-row">\n            <div class="field">\n              <label for="start-node-select">Nút khởi phát</label>\n              <select id="start-node-select">\n                <option value="3" selected>Nút 3 (A/D1)</option>\n                <option value="9">Nút 9 (A/D1)</option>\n                <option value="17">Nút 17 (B/D2)</option>\n                <option value="25">Nút 25 (B/D2)</option>\n              </select>\n            </div>\n            <div class="field">\n              <label for="multicast-group-select">Chế độ Multicast</label>\n              <select id="multicast-group-select">\n                <option value="target" selected>Nhóm vùng xe</option>\n                <option value="auto">Cục bộ → Mở rộng</option>\n                <option value="A">Nhóm A (3, 9)</option>\n                <option value="B">Nhóm B (17, 25)</option>\n              </select>\n            </div>\n          </div>\n\n          <div class="field">\n            <label for="method-select">Phương pháp hiển thị</label>\n            <select id="method-select">\n              <option value="broadcast">1a. Broadcast (Toàn mạng)</option>\n              <option value="multicast">1b. Multicast (Nhóm nút)</option>\n              <option value="forwarding" selected>2. Forwarding Pointers</option>\n              <option value="home_based">3. Home-based</option>\n              <option value="chord">4. DHT – Chord (Successor)</option>\n              <option value="hierarchical">5. Hierarchical (Phân cấp)</option>\n            </select>\n          </div>\n\n          <div class="btn-stack">\n            <button type="button" class="btn btn-accent btn-full" id="btn-compare-all">\n              <svg class="icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true">\n                <line x1="18" y1="20" x2="18" y2="10"></line>\n                <line x1="12" y1="20" x2="12" y2="4"></line>\n                <line x1="6" y1="20" x2="6" y2="14"></line>\n              </svg>\n              <span>So sánh tất cả 5 phương pháp</span>\n            </button>\n            <button type="button" class="btn btn-secondary btn-full" id="btn-search-single">\n              <span>Chạy riêng phương pháp đang chọn</span>\n            </button>\n          </div>\n        </section>\n\n        <!-- Panel 3: Recent Mobility Log -->\n        <section class="panel">\n          <div class="panel-header">\n            <h2 class="panel-title">\n              <svg class="icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true">\n                <polyline points="22 12 18 12 15 21 9 3 6 12 2 12"></polyline>\n              </svg>\n              <span>Nhật ký Di chuyển &amp; Đổi IP</span>\n            </h2>\n            <span class="badge-muted mono" id="move-count-badge">0 chặng</span>\n          </div>\n          <div id="move-log-list" class="move-log-list">\n            <p class="empty-hint">Chưa có di chuyển. Hãy chọn nút đích hoặc bấm "Chạy Thực nghiệm YC3".</p>\n          </div>\n        </section>\n      </aside>\n\n      <!-- Right Stage -->\n      <section class="stage" aria-label="Khu vực trực quan hóa và so sánh">\n        <!-- KPI Strip -->\n        <div class="kpi-strip">\n          <article class="kpi-card">\n            <span class="kpi-label">Ô tô đang theo dõi</span>\n            <strong class="kpi-value mono" id="kpi-car">CAR-01</strong>\n            <span class="kpi-meta" id="kpi-car-model">VinFast VF8 · Home: Nút 3</span>\n          </article>\n          <article class="kpi-card">\n            <span class="kpi-label">Vị trí &amp; Địa chỉ hiện tại</span>\n            <strong class="kpi-value mono text-accent" id="kpi-addr">10.0.3.101</strong>\n            <span class="kpi-meta" id="kpi-node">Đang ở Nút 3 · Nhóm A</span>\n          </article>\n          <article class="kpi-card">\n            <span class="kpi-label">Khóa băm DHT – Chord</span>\n            <strong class="kpi-value mono" id="kpi-chord">k = 4 → Nút 9</strong>\n            <span class="kpi-meta">Vòng 5-bit (0..31) · Successor</span>\n          </article>\n          <article class="kpi-card">\n            <span class="kpi-label">Phương pháp đang xem</span>\n            <strong class="kpi-value mono" id="kpi-method-hops">—</strong>\n            <span class="kpi-meta" id="kpi-method-name">Bấm "So sánh" hoặc "YC3"</span>\n          </article>\n        </div>\n\n        <!-- Topology Visualizer Card -->\n        <section class="panel visualizer-panel">\n          <div class="visualizer-header">\n            <div class="tabs" role="tablist" aria-label="Chế độ đồ thị thuật toán">\n              <button type="button" class="tab" role="tab" data-view="broadcast" aria-selected="false">Broadcast / Multicast</button>\n              <button type="button" class="tab" role="tab" data-view="forwarding" aria-selected="true">Forwarding Pointers</button>\n              <button type="button" class="tab" role="tab" data-view="home_based" aria-selected="false">Home-based</button>\n              <button type="button" class="tab" role="tab" data-view="chord" aria-selected="false">DHT – Chord (0..31)</button>\n              <button type="button" class="tab" role="tab" data-view="hierarchical" aria-selected="false">Hierarchical (Cây)</button>\n            </div>\n\n            <div class="playback-controls">\n              <span class="step-counter mono" id="step-counter">Sẵn sàng</span>\n              <button type="button" class="btn btn-sm btn-secondary" id="btn-replay" title="Phát lại hiệu ứng từng bước">\n                <svg class="icon-sm" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true">\n                  <polygon points="5 3 19 12 5 21 5 3"></polygon>\n                </svg>\n                <span>Phát lại</span>\n              </button>\n            </div>\n          </div>\n\n          <div class="canvas-wrap">\n            <svg id="topology-svg" viewBox="0 0 860 360" role="img" aria-label="Sơ đồ trực quan hóa thuật toán định vị ô tô"></svg>\n          </div>\n\n          <div class="legend-bar" id="legend-bar">\n            <span class="legend-item"><i class="swatch swatch-node"></i>Nút mạng (3, 9, 17, 25)</span>\n            <span class="legend-item"><i class="swatch swatch-dir"></i>Nút thư mục (R, D1, D2)</span>\n            <span class="legend-item"><i class="swatch swatch-active"></i>Đường đi truy vấn</span>\n            <span class="legend-item"><i class="swatch swatch-found"></i>Nút tìm thấy / đích</span>\n          </div>\n        </section>\n\n        <!-- Bottom Analytics Grid: Trace + Comparison -->\n        <div class="analytics-grid">\n          <!-- Step-by-Step Trace -->\n          <section class="panel">\n            <div class="panel-header">\n              <h2 class="panel-title">\n                <svg class="icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true">\n                  <line x1="8" y1="6" x2="21" y2="6"></line>\n                  <line x1="8" y1="12" x2="21" y2="12"></line>\n                  <line x1="8" y1="18" x2="21" y2="18"></line>\n                  <line x1="3" y1="6" x2="3.01" y2="6"></line>\n                  <line x1="3" y1="12" x2="3.01" y2="12"></line>\n                  <line x1="3" y1="18" x2="3.01" y2="18"></line>\n                </svg>\n                <span>Quá trình tìm kiếm từng bước</span>\n              </h2>\n              <span class="badge-accent mono" id="trace-path-pill">—</span>\n            </div>\n            <div id="trace-list" class="trace-list">\n              <p class="empty-hint">Chạy tìm kiếm hoặc Thực nghiệm Yêu cầu 3 để xem chi tiết từng bước liên hệ nút.</p>\n            </div>\n          </section>\n\n          <!-- Comparison Bar Chart & Table -->\n          <section class="panel">\n            <div class="panel-header">\n              <h2 class="panel-title">\n                <svg class="icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true">\n                  <rect x="3" y="3" width="18" height="18" rx="2"></rect>\n                  <line x1="3" y1="9" x2="21" y2="9"></line>\n                  <line x1="9" y1="21" x2="9" y2="9"></line>\n                </svg>\n                <span>So sánh số nút cần liên hệ</span>\n              </h2>\n              <div class="quick-origin">\n                <button type="button" class="chip" id="btn-origin-3" data-origin="3">Từ Nút 3</button>\n                <button type="button" class="chip" id="btn-origin-17" data-origin="17">Từ Nút 17</button>\n              </div>\n            </div>\n            <p class="panel-hint">Nhấp vào từng dòng phương pháp để xem đồ thị &amp; lộ trình tương ứng.</p>\n            <div id="comparison-chart" class="comparison-chart">\n              <p class="empty-hint">Chưa có dữ liệu so sánh.</p>\n            </div>\n          </section>\n        </div>\n      </section>\n    </main>\n  </div>\n\n  <script src="/app.js"></script>\n</body>\n</html>\n'

WEB_STYLES_CSS: str = '/* Connected Car Locator — UI/UX Pro Max Dark Mode OLED Design System */\n:root {\n  --color-primary: #1E293B;\n  --color-on-primary: #FFFFFF;\n  --color-secondary: #334155;\n  --color-on-secondary: #FFFFFF;\n  --color-accent: #22C55E;\n  --color-on-accent: #0F172A;\n  --color-background: #0F172A;\n  --color-foreground: #F8FAFC;\n  --color-card: #1B2336;\n  --color-card-foreground: #F8FAFC;\n  --color-muted: #272F42;\n  --color-muted-foreground: #94A3B8;\n  --color-border: #475569;\n  --color-border-subtle: #2D3B52;\n  --color-destructive: #EF4444;\n  --color-ring: #FFFFFF;\n\n  /* Semantic Algorithm Colors */\n  --algo-broadcast: #38BDF8;\n  --algo-multicast: #0EA5E9;\n  --algo-forwarding: #F59E0B;\n  --algo-home: #22C55E;\n  --algo-chord: #A78BFA;\n  --algo-hierarchical: #2DD4BF;\n\n  --font-heading: "Fira Code", ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;\n  --font-body: "Fira Sans", system-ui, -apple-system, "Segoe UI", Roboto, sans-serif;\n\n  --space-xs: 4px;\n  --space-sm: 8px;\n  --space-md: 16px;\n  --space-lg: 24px;\n  --radius-sm: 6px;\n  --radius-md: 10px;\n  --radius-lg: 12px;\n}\n\n*,\n*::before,\n*::after {\n  box-sizing: border-box;\n}\n\nhtml,\nbody {\n  margin: 0;\n  padding: 0;\n  min-height: 100%;\n  background-color: var(--color-background);\n  color: var(--color-foreground);\n  font-family: var(--font-body);\n  font-size: 15px;\n  line-height: 1.5;\n  -webkit-font-smoothing: antialiased;\n}\n\n.mono {\n  font-family: var(--font-heading);\n}\n\n.text-accent {\n  color: var(--color-accent);\n}\n\n/* Focus Accessibility */\nbutton:focus-visible,\nselect:focus-visible,\ninput:focus-visible {\n  outline: 2px solid var(--color-accent);\n  outline-offset: 2px;\n}\n\n/* App Shell */\n.app-shell {\n  max-width: 1560px;\n  margin: 0 auto;\n  padding: var(--space-md);\n  display: flex;\n  flex-direction: column;\n  gap: var(--space-md);\n}\n\n/* Top Bar */\n.topbar {\n  background: var(--color-card);\n  border: 1px solid var(--color-border-subtle);\n  border-radius: var(--radius-lg);\n  padding: 12px 18px;\n  display: flex;\n  align-items: center;\n  justify-content: space-between;\n  gap: var(--space-md);\n  flex-wrap: wrap;\n}\n\n.topbar-brand {\n  display: flex;\n  align-items: center;\n  gap: 12px;\n}\n\n.brand-mark {\n  width: 40px;\n  height: 40px;\n  border-radius: var(--radius-md);\n  background: rgba(34, 197, 94, 0.14);\n  border: 1px solid rgba(34, 197, 94, 0.45);\n  color: var(--color-accent);\n  display: grid;\n  place-items: center;\n  flex-shrink: 0;\n}\n\n.brand-mark svg {\n  width: 22px;\n  height: 22px;\n}\n\n.brand-title {\n  margin: 0;\n  font-family: var(--font-heading);\n  font-size: 18px;\n  font-weight: 700;\n  letter-spacing: -0.02em;\n  color: var(--color-foreground);\n}\n\n.brand-subtitle {\n  margin: 2px 0 0;\n  font-size: 13px;\n  color: var(--color-muted-foreground);\n}\n\n.topbar-actions {\n  display: flex;\n  align-items: center;\n  gap: 10px;\n  flex-wrap: wrap;\n}\n\n.status-pill {\n  display: inline-flex;\n  align-items: center;\n  gap: 8px;\n  padding: 6px 12px;\n  border-radius: 999px;\n  background: var(--color-muted);\n  border: 1px solid var(--color-border-subtle);\n  font-family: var(--font-heading);\n  font-size: 12px;\n  color: var(--color-foreground);\n}\n\n.status-dot {\n  width: 8px;\n  height: 8px;\n  border-radius: 50%;\n  background: var(--color-accent);\n  box-shadow: 0 0 8px rgba(34, 197, 94, 0.8);\n}\n\n/* Toast Banner */\n.toast-banner {\n  padding: 10px 16px;\n  border-radius: var(--radius-md);\n  background: rgba(34, 197, 94, 0.12);\n  border: 1px solid rgba(34, 197, 94, 0.45);\n  color: var(--color-foreground);\n  font-size: 14px;\n}\n\n.toast-banner.error {\n  background: rgba(239, 68, 68, 0.15);\n  border-color: rgba(239, 68, 68, 0.6);\n  color: #FECACA;\n}\n\n/* Buttons */\n.btn {\n  display: inline-flex;\n  align-items: center;\n  justify-content: center;\n  gap: 8px;\n  min-height: 40px;\n  padding: 8px 14px;\n  border-radius: var(--radius-sm);\n  border: 1px solid transparent;\n  font-family: var(--font-body);\n  font-size: 14px;\n  font-weight: 600;\n  cursor: pointer;\n  transition: background-color 180ms ease, border-color 180ms ease, transform 150ms ease;\n}\n\n.btn:active {\n  transform: translateY(1px);\n}\n\n.btn-accent {\n  background: var(--color-accent);\n  color: var(--color-on-accent);\n}\n\n.btn-accent:hover {\n  background: #16A34A;\n}\n\n.btn-secondary {\n  background: var(--color-secondary);\n  color: var(--color-on-secondary);\n  border-color: var(--color-border);\n}\n\n.btn-secondary:hover {\n  background: #475569;\n}\n\n.btn-sm {\n  min-height: 32px;\n  padding: 4px 10px;\n  font-size: 13px;\n}\n\n.btn-full {\n  width: 100%;\n}\n\n.btn-link {\n  background: none;\n  border: none;\n  color: var(--color-accent);\n  font-family: var(--font-body);\n  font-size: 13px;\n  font-weight: 600;\n  cursor: pointer;\n  padding: 4px 6px;\n  border-radius: var(--radius-sm);\n}\n\n.btn-link:hover {\n  background: rgba(34, 197, 94, 0.12);\n}\n\n.icon {\n  width: 16px;\n  height: 16px;\n  flex-shrink: 0;\n}\n\n.icon-sm {\n  width: 14px;\n  height: 14px;\n  flex-shrink: 0;\n}\n\n/* Main Workspace Layout */\n.workspace {\n  display: grid;\n  grid-template-columns: 340px minmax(0, 1fr);\n  gap: var(--space-md);\n  align-items: start;\n}\n\n.control-rail {\n  display: flex;\n  flex-direction: column;\n  gap: var(--space-md);\n}\n\n.stage {\n  display: flex;\n  flex-direction: column;\n  gap: var(--space-md);\n  min-width: 0;\n}\n\n/* Panels */\n.panel {\n  background: var(--color-card);\n  border: 1px solid var(--color-border-subtle);\n  border-radius: var(--radius-lg);\n  padding: var(--space-md);\n}\n\n.panel-header {\n  display: flex;\n  align-items: center;\n  justify-content: space-between;\n  gap: 8px;\n  margin-bottom: 12px;\n}\n\n.panel-title {\n  margin: 0;\n  display: flex;\n  align-items: center;\n  gap: 8px;\n  font-size: 14px;\n  font-weight: 600;\n  color: var(--color-foreground);\n}\n\n.panel-title .icon {\n  color: var(--color-accent);\n}\n\n.panel-hint {\n  margin: -4px 0 12px;\n  font-size: 12px;\n  color: var(--color-muted-foreground);\n}\n\n/* Form Elements */\n.field {\n  display: flex;\n  flex-direction: column;\n  gap: 5px;\n  margin-bottom: 10px;\n}\n\n.field label {\n  font-size: 12px;\n  font-weight: 500;\n  color: var(--color-muted-foreground);\n}\n\n.field input,\n.field select {\n  width: 100%;\n  min-height: 38px;\n  padding: 7px 10px;\n  border-radius: var(--radius-sm);\n  border: 1px solid var(--color-border);\n  background: var(--color-background);\n  color: var(--color-foreground);\n  font-family: var(--font-body);\n  font-size: 14px;\n}\n\n.form-row {\n  display: grid;\n  grid-template-columns: 1fr 1fr;\n  gap: 8px;\n}\n\n.subform {\n  background: var(--color-muted);\n  border: 1px solid var(--color-border-subtle);\n  border-radius: var(--radius-md);\n  padding: 12px;\n  margin-bottom: 12px;\n}\n\n.btn-stack {\n  display: flex;\n  flex-direction: column;\n  gap: 8px;\n  margin-top: 6px;\n}\n\n/* Fleet Car List */\n.car-list {\n  display: flex;\n  flex-direction: column;\n  gap: 6px;\n  margin-bottom: 12px;\n}\n\n.car-item {\n  width: 100%;\n  text-align: left;\n  background: var(--color-muted);\n  border: 1px solid var(--color-border-subtle);\n  border-radius: var(--radius-sm);\n  padding: 9px 11px;\n  color: var(--color-foreground);\n  cursor: pointer;\n  display: flex;\n  align-items: center;\n  justify-content: space-between;\n  gap: 8px;\n  transition: border-color 160ms ease, background-color 160ms ease;\n}\n\n.car-item:hover {\n  border-color: var(--color-border);\n}\n\n.car-item.selected {\n  border-color: var(--color-accent);\n  background: rgba(34, 197, 94, 0.1);\n}\n\n.car-item-main {\n  display: flex;\n  flex-direction: column;\n  min-width: 0;\n}\n\n.car-item-id {\n  font-family: var(--font-heading);\n  font-size: 13px;\n  font-weight: 700;\n}\n\n.car-item-meta {\n  font-size: 12px;\n  color: var(--color-muted-foreground);\n  white-space: nowrap;\n  overflow: hidden;\n  text-overflow: ellipsis;\n}\n\n.car-item-loc {\n  text-align: right;\n  flex-shrink: 0;\n}\n\n.node-tag {\n  display: inline-block;\n  padding: 2px 7px;\n  border-radius: 999px;\n  font-family: var(--font-heading);\n  font-size: 11px;\n  font-weight: 600;\n  background: var(--color-primary);\n  border: 1px solid var(--color-border);\n  color: var(--color-foreground);\n}\n\n.car-item-ip {\n  display: block;\n  margin-top: 2px;\n  font-family: var(--font-heading);\n  font-size: 11px;\n  color: var(--color-muted-foreground);\n}\n\n/* Quick Move Grid */\n.move-box {\n  border-top: 1px solid var(--color-border-subtle);\n  padding-top: 10px;\n}\n\n.move-box-label {\n  font-size: 12px;\n  color: var(--color-muted-foreground);\n  margin-bottom: 8px;\n}\n\n.node-btn-grid {\n  display: grid;\n  grid-template-columns: repeat(4, 1fr);\n  gap: 6px;\n}\n\n.node-btn {\n  min-height: 36px;\n  border-radius: var(--radius-sm);\n  border: 1px solid var(--color-border);\n  background: var(--color-primary);\n  color: var(--color-foreground);\n  font-family: var(--font-heading);\n  font-size: 12px;\n  font-weight: 600;\n  cursor: pointer;\n  transition: background-color 150ms ease, border-color 150ms ease;\n}\n\n.node-btn:hover:not(:disabled) {\n  border-color: var(--color-accent);\n  background: rgba(34, 197, 94, 0.14);\n}\n\n.node-btn:disabled {\n  opacity: 0.45;\n  cursor: not-allowed;\n  border-color: var(--color-accent);\n}\n\n/* Move Log */\n.move-log-list {\n  display: flex;\n  flex-direction: column;\n  gap: 6px;\n  max-height: 220px;\n  overflow-y: auto;\n}\n\n.move-log-item {\n  background: var(--color-muted);\n  border-left: 3px solid var(--color-accent);\n  border-radius: 4px;\n  padding: 7px 10px;\n  font-size: 12px;\n}\n\n.move-log-top {\n  display: flex;\n  justify-content: space-between;\n  font-family: var(--font-heading);\n  font-weight: 600;\n  color: var(--color-foreground);\n}\n\n.move-log-ip {\n  font-family: var(--font-heading);\n  font-size: 11px;\n  color: var(--color-muted-foreground);\n  margin-top: 2px;\n}\n\n/* KPI Strip */\n.kpi-strip {\n  display: grid;\n  grid-template-columns: repeat(4, minmax(0, 1fr));\n  gap: 12px;\n}\n\n.kpi-card {\n  background: var(--color-card);\n  border: 1px solid var(--color-border-subtle);\n  border-radius: var(--radius-lg);\n  padding: 12px 14px;\n  display: flex;\n  flex-direction: column;\n  gap: 3px;\n}\n\n.kpi-label {\n  font-size: 12px;\n  color: var(--color-muted-foreground);\n}\n\n.kpi-value {\n  font-size: 18px;\n  font-weight: 700;\n  color: var(--color-foreground);\n  white-space: nowrap;\n  overflow: hidden;\n  text-overflow: ellipsis;\n}\n\n.kpi-meta {\n  font-size: 12px;\n  color: var(--color-muted-foreground);\n}\n\n/* Visualizer */\n.visualizer-panel {\n  padding: 14px 16px;\n}\n\n.visualizer-header {\n  display: flex;\n  align-items: center;\n  justify-content: space-between;\n  gap: 12px;\n  flex-wrap: wrap;\n  margin-bottom: 12px;\n}\n\n.tabs {\n  display: flex;\n  gap: 6px;\n  flex-wrap: wrap;\n}\n\n.tab {\n  min-height: 34px;\n  padding: 6px 11px;\n  border-radius: var(--radius-sm);\n  border: 1px solid var(--color-border-subtle);\n  background: var(--color-primary);\n  color: var(--color-muted-foreground);\n  font-family: var(--font-body);\n  font-size: 13px;\n  font-weight: 600;\n  cursor: pointer;\n  transition: all 160ms ease;\n}\n\n.tab:hover {\n  color: var(--color-foreground);\n  border-color: var(--color-border);\n}\n\n.tab[aria-selected="true"] {\n  background: rgba(34, 197, 94, 0.16);\n  border-color: var(--color-accent);\n  color: var(--color-foreground);\n}\n\n.playback-controls {\n  display: flex;\n  align-items: center;\n  gap: 10px;\n}\n\n.step-counter {\n  font-size: 12px;\n  color: var(--color-muted-foreground);\n}\n\n.canvas-wrap {\n  background: #0B1222;\n  border: 1px solid var(--color-border-subtle);\n  border-radius: var(--radius-md);\n  overflow: hidden;\n}\n\n#topology-svg {\n  display: block;\n  width: 100%;\n  height: auto;\n  max-height: 370px;\n}\n\n.legend-bar {\n  display: flex;\n  flex-wrap: wrap;\n  gap: 16px;\n  margin-top: 10px;\n  font-size: 12px;\n  color: var(--color-muted-foreground);\n}\n\n.legend-item {\n  display: inline-flex;\n  align-items: center;\n  gap: 6px;\n}\n\n.swatch {\n  display: inline-block;\n  width: 10px;\n  height: 10px;\n  border-radius: 3px;\n}\n\n.swatch-node { background: #1E293B; border: 1.5px solid #94A3B8; }\n.swatch-dir { background: #134E4A; border: 1.5px solid #2DD4BF; }\n.swatch-active { background: #F59E0B; }\n.swatch-found { background: #22C55E; }\n\n/* Bottom Analytics Grid */\n.analytics-grid {\n  display: grid;\n  grid-template-columns: 1fr 1fr;\n  gap: var(--space-md);\n}\n\n.badge-muted {\n  padding: 2px 8px;\n  border-radius: 999px;\n  font-size: 11px;\n  background: var(--color-muted);\n  color: var(--color-muted-foreground);\n}\n\n.badge-accent {\n  padding: 3px 9px;\n  border-radius: 999px;\n  font-size: 11px;\n  background: rgba(34, 197, 94, 0.14);\n  border: 1px solid rgba(34, 197, 94, 0.45);\n  color: var(--color-accent);\n}\n\n.quick-origin {\n  display: flex;\n  gap: 6px;\n}\n\n.chip {\n  min-height: 28px;\n  padding: 3px 9px;\n  border-radius: 999px;\n  border: 1px solid var(--color-border);\n  background: var(--color-primary);\n  color: var(--color-muted-foreground);\n  font-family: var(--font-heading);\n  font-size: 11px;\n  cursor: pointer;\n}\n\n.chip.active,\n.chip:hover {\n  border-color: var(--color-accent);\n  color: var(--color-foreground);\n  background: rgba(34, 197, 94, 0.15);\n}\n\n/* Trace Timeline */\n.trace-list {\n  display: flex;\n  flex-direction: column;\n  gap: 8px;\n}\n\n.trace-step {\n  display: grid;\n  grid-template-columns: 30px minmax(0, 1fr);\n  gap: 10px;\n  align-items: start;\n  padding: 9px 11px;\n  border-radius: var(--radius-sm);\n  background: var(--color-muted);\n  border: 1px solid var(--color-border-subtle);\n  transition: border-color 180ms ease, background-color 180ms ease;\n}\n\n.trace-step.active-hop {\n  border-color: #F59E0B;\n  background: rgba(245, 158, 11, 0.12);\n}\n\n.trace-step.found-hop {\n  border-color: var(--color-accent);\n  background: rgba(34, 197, 94, 0.12);\n}\n\n.hop-num {\n  width: 28px;\n  height: 28px;\n  border-radius: 50%;\n  background: var(--color-primary);\n  border: 1px solid var(--color-border);\n  display: grid;\n  place-items: center;\n  font-family: var(--font-heading);\n  font-size: 12px;\n  font-weight: 700;\n}\n\n.trace-step.found-hop .hop-num {\n  background: var(--color-accent);\n  color: var(--color-on-accent);\n  border-color: var(--color-accent);\n}\n\n.trace-head {\n  display: flex;\n  align-items: center;\n  gap: 8px;\n  margin-bottom: 2px;\n}\n\n.trace-node-pill {\n  font-family: var(--font-heading);\n  font-size: 12px;\n  font-weight: 700;\n  color: var(--color-foreground);\n}\n\n.trace-action {\n  font-size: 11px;\n  text-transform: uppercase;\n  letter-spacing: 0.04em;\n  color: var(--color-muted-foreground);\n}\n\n.trace-detail {\n  margin: 0;\n  font-size: 13px;\n  color: #CBD5E1;\n}\n\n/* Comparison Bars */\n.comparison-chart {\n  display: flex;\n  flex-direction: column;\n  gap: 8px;\n}\n\n.cmp-row {\n  width: 100%;\n  text-align: left;\n  background: var(--color-muted);\n  border: 1px solid var(--color-border-subtle);\n  border-radius: var(--radius-sm);\n  padding: 10px 12px;\n  color: var(--color-foreground);\n  cursor: pointer;\n  transition: border-color 160ms ease, background-color 160ms ease;\n}\n\n.cmp-row:hover {\n  border-color: var(--color-border);\n}\n\n.cmp-row.active {\n  border-color: var(--color-accent);\n  background: rgba(34, 197, 94, 0.1);\n}\n\n.cmp-row-top {\n  display: flex;\n  justify-content: space-between;\n  align-items: baseline;\n  gap: 8px;\n  margin-bottom: 6px;\n}\n\n.cmp-name {\n  font-size: 13px;\n  font-weight: 600;\n}\n\n.cmp-count {\n  font-family: var(--font-heading);\n  font-size: 13px;\n  font-weight: 700;\n}\n\n.cmp-track {\n  height: 8px;\n  border-radius: 999px;\n  background: var(--color-background);\n  overflow: hidden;\n  margin-bottom: 5px;\n}\n\n.cmp-fill {\n  height: 100%;\n  border-radius: 999px;\n  transition: width 300ms ease;\n}\n\n.cmp-path {\n  font-family: var(--font-heading);\n  font-size: 11px;\n  color: var(--color-muted-foreground);\n}\n\n.empty-hint {\n  margin: 0;\n  font-size: 13px;\n  color: var(--color-muted-foreground);\n  padding: 12px 4px;\n}\n\n/* Responsive Breakpoints */\n@media (max-width: 1180px) {\n  .workspace {\n    grid-template-columns: 1fr;\n  }\n  .kpi-strip {\n    grid-template-columns: repeat(2, minmax(0, 1fr));\n  }\n}\n\n@media (max-width: 820px) {\n  .analytics-grid {\n    grid-template-columns: 1fr;\n  }\n}\n\n@media (max-width: 520px) {\n  .kpi-strip {\n    grid-template-columns: 1fr;\n  }\n  .form-row {\n    grid-template-columns: 1fr;\n  }\n}\n\n@media (prefers-reduced-motion: reduce) {\n  *,\n  *::before,\n  *::after {\n    transition-duration: 0.01ms !important;\n    animation-duration: 0.01ms !important;\n  }\n}\n'

WEB_APP_JS: str = '/* Connected Car Locator — Interactive Visualizer & API Controller */\n\nconst ALGO_COLORS = {\n  broadcast: "#38BDF8",\n  multicast: "#0EA5E9",\n  forwarding: "#F59E0B",\n  home_based: "#22C55E",\n  chord: "#A78BFA",\n  hierarchical: "#2DD4BF",\n};\n\nconst ACTION_LABELS = {\n  query: "Khởi phát",\n  forward: "Chuyển tiếp",\n  miss: "Không thấy",\n  found: "Tìm thấy",\n  home_hit: "Tra Home Agent",\n  ascend: "Đi lên cha",\n  descend: "Đi xuống con",\n};\n\nconst state = {\n  network: null,\n  selectedCarId: "CAR-01",\n  activeView: "forwarding",\n  comparisonResults: [],\n  activeResult: null,\n  animStepIndex: -1,\n  animTimer: null,\n};\n\nconst $ = (id) => document.getElementById(id);\n\nfunction showToast(message, isError = false) {\n  const el = $("toast-banner");\n  el.textContent = message;\n  el.className = isError ? "toast-banner error" : "toast-banner";\n  el.hidden = false;\n  clearTimeout(showToast._t);\n  showToast._t = setTimeout(() => {\n    el.hidden = true;\n  }, 4500);\n}\n\nasync function api(path, method = "GET", body = null) {\n  const opts = { method, headers: {} };\n  if (body !== null) {\n    opts.headers["Content-Type"] = "application/json";\n    opts.body = JSON.stringify(body);\n  }\n  const res = await fetch(path, opts);\n  const data = await res.json();\n  if (!res.ok) {\n    throw new Error(data.error || "Yêu cầu thất bại.");\n  }\n  return data;\n}\n\nfunction getSelectedCar() {\n  if (!state.network) return null;\n  return (\n    state.network.cars.find((c) => c.car_id === state.selectedCarId) ||\n    state.network.cars[0] ||\n    null\n  );\n}\n\nfunction renderFleetAndControls() {\n  const net = state.network;\n  if (!net) return;\n\n  $("status-summary").textContent = `${net.nodes.length} nút · ${net.cars.length} ô tô`;\n\n  const carList = $("car-list");\n  const select = $("search-car-select");\n  const prevSelect = state.selectedCarId;\n\n  carList.innerHTML = "";\n  select.innerHTML = "";\n\n  net.cars.forEach((car) => {\n    const btn = document.createElement("button");\n    btn.type = "button";\n    btn.className = `car-item${car.car_id === state.selectedCarId ? " selected" : ""}`;\n    btn.setAttribute("role", "option");\n    btn.setAttribute("aria-selected", String(car.car_id === state.selectedCarId));\n    btn.innerHTML = `\n      <span class="car-item-main">\n        <span class="car-item-id">${car.car_id}</span>\n        <span class="car-item-meta">${car.model} · Home: ${car.home_node}</span>\n      </span>\n      <span class="car-item-loc">\n        <span class="node-tag">Nút ${car.current_node}</span>\n        <span class="car-item-ip">${car.access_address}</span>\n      </span>\n    `;\n    btn.addEventListener("click", () => {\n      state.selectedCarId = car.car_id;\n      $("search-car-select").value = car.car_id;\n      renderAll();\n    });\n    carList.appendChild(btn);\n\n    const opt = document.createElement("option");\n    opt.value = car.car_id;\n    opt.textContent = `${car.car_id} (${car.model} — Nút ${car.current_node})`;\n    select.appendChild(opt);\n  });\n\n  if (net.cars.some((c) => c.car_id === prevSelect)) {\n    select.value = prevSelect;\n  }\n\n  const car = getSelectedCar();\n  if (car) {\n    $("selected-car-label").textContent = car.car_id;\n    $("kpi-car").textContent = car.car_id;\n    $("kpi-car-model").textContent = `${car.model} · Home: Nút ${car.home_node}`;\n    $("kpi-addr").textContent = car.access_address;\n    $("kpi-node").textContent = `Đang ở Nút ${car.current_node} · Nhóm ${car.multicast_group}`;\n    $("kpi-chord").textContent = `k = ${car.chord_key} → Nút ${car.chord_owner}`;\n\n    document.querySelectorAll("[data-move-node]").forEach((btn) => {\n      const nid = Number(btn.dataset.moveNode);\n      btn.disabled = nid === car.current_node;\n    });\n  }\n\n  // Move log\n  const logWrap = $("move-log-list");\n  $("move-count-badge").textContent = `${net.move_log.length} chặng`;\n  if (net.move_log.length === 0) {\n    logWrap.innerHTML =\n      \'<p class="empty-hint">Chưa có di chuyển. Hãy chọn nút đích hoặc bấm "Chạy Thực nghiệm YC3".</p>\';\n  } else {\n    logWrap.innerHTML = [...net.move_log]\n      .reverse()\n      .map(\n        (ev) => `\n        <div class="move-log-item">\n          <div class="move-log-top">\n            <span>#${ev.step} ${ev.car_id}</span>\n            <span>Nút ${ev.from_node} → Nút ${ev.to_node}</span>\n          </div>\n          <div class="move-log-ip">${ev.old_address} → ${ev.new_address}</div>\n        </div>\n      `\n      )\n      .join("");\n  }\n\n  // Origin quick chips\n  const startNode = Number($("start-node-select").value);\n  $("btn-origin-3").classList.toggle("active", startNode === 3);\n  $("btn-origin-17").classList.toggle("active", startNode === 17);\n}\n\nfunction renderTrace() {\n  const res = state.activeResult;\n  const wrap = $("trace-list");\n  if (!res) {\n    $("trace-path-pill").textContent = "—";\n    $("kpi-method-hops").textContent = "—";\n    $("kpi-method-name").textContent = \'Bấm "So sánh" hoặc "YC3"\';\n    wrap.innerHTML =\n      \'<p class="empty-hint">Chạy tìm kiếm hoặc Thực nghiệm Yêu cầu 3 để xem chi tiết từng bước liên hệ nút.</p>\';\n    return;\n  }\n\n  const pathStr = res.steps.map((s) => s.node).join(" → ");\n  $("trace-path-pill").textContent = pathStr || "—";\n  const extra =\n    res.method_key === "hierarchical" ? ` (${res.leaf_nodes_contacted} lá)` : "";\n  $("kpi-method-hops").textContent = `${res.contacted_nodes} nút${extra}`;\n  $("kpi-method-name").textContent = `${res.method_name} · Từ Nút ${res.start_node}`;\n\n  wrap.innerHTML = res.steps\n    .map((s, idx) => {\n      const isCurrent = idx === state.animStepIndex;\n      const isFound = s.action === "found" && (state.animStepIndex === -1 || idx <= state.animStepIndex);\n      const cls = isFound ? "trace-step found-hop" : isCurrent ? "trace-step active-hop" : "trace-step";\n      return `\n        <div class="${cls}">\n          <div class="hop-num">${s.hop}</div>\n          <div>\n            <div class="trace-head">\n              <span class="trace-node-pill">Nút ${s.node}</span>\n              <span class="trace-action">${ACTION_LABELS[s.action] || s.action}</span>\n            </div>\n            <p class="trace-detail">${s.detail}</p>\n          </div>\n        </div>\n      `;\n    })\n    .join("");\n}\n\nfunction renderComparisonChart() {\n  const wrap = $("comparison-chart");\n  const list = state.comparisonResults;\n  if (!list || list.length === 0) {\n    wrap.innerHTML = \'<p class="empty-hint">Chưa có dữ liệu so sánh. Hãy bấm "So sánh tất cả 5 phương pháp".</p>\';\n    return;\n  }\n\n  const maxNodes = Math.max(...list.map((r) => r.contacted_nodes), 5);\n  wrap.innerHTML = "";\n\n  list.forEach((res) => {\n    const row = document.createElement("button");\n    row.type = "button";\n    const isActive = state.activeResult && state.activeResult.method_key === res.method_key;\n    row.className = `cmp-row${isActive ? " active" : ""}`;\n    const pct = Math.max(12, Math.round((res.contacted_nodes / maxNodes) * 100));\n    const color = ALGO_COLORS[res.method_key] || "#22C55E";\n    const extra =\n      res.method_key === "hierarchical"\n        ? ` (${res.leaf_nodes_contacted} nút lá + ${res.metadata.directory_nodes_contacted || 0} thư mục)`\n        : "";\n    const path = res.steps.map((s) => s.node).join(" → ");\n\n    row.innerHTML = `\n      <div class="cmp-row-top">\n        <span class="cmp-name">${res.method_name}</span>\n        <span class="cmp-count" style="color:${color}">${res.contacted_nodes} nút${extra}</span>\n      </div>\n      <div class="cmp-track">\n        <div class="cmp-fill" style="width:${pct}%; background:${color}"></div>\n      </div>\n      <div class="cmp-path">Lộ trình: ${path}</div>\n    `;\n    row.addEventListener("click", () => {\n      selectResultAndAnimate(res);\n    });\n    wrap.appendChild(row);\n  });\n}\n\nfunction setActiveTab(viewKey) {\n  const mapped = viewKey === "multicast" ? "broadcast" : viewKey;\n  state.activeView = mapped;\n  document.querySelectorAll(".tab").forEach((tab) => {\n    tab.setAttribute("aria-selected", String(tab.dataset.view === mapped));\n  });\n}\n\nfunction selectResultAndAnimate(res) {\n  state.activeResult = res;\n  $("method-select").value = res.method_key;\n  setActiveTab(res.method_key);\n  startPlayback();\n}\n\nfunction startPlayback() {\n  clearInterval(state.animTimer);\n  const res = state.activeResult;\n  if (!res || res.steps.length === 0) {\n    state.animStepIndex = -1;\n    $("step-counter").textContent = "Sẵn sàng";\n    renderAllVisuals();\n    return;\n  }\n\n  const reduced = window.matchMedia("(prefers-reduced-motion: reduce)").matches;\n  if (reduced) {\n    state.animStepIndex = res.steps.length - 1;\n    $("step-counter").textContent = `Hoàn tất (${res.steps.length}/${res.steps.length})`;\n    renderAllVisuals();\n    return;\n  }\n\n  state.animStepIndex = 0;\n  $("step-counter").textContent = `Bước 1/${res.steps.length}`;\n  renderAllVisuals();\n\n  state.animTimer = setInterval(() => {\n    if (state.animStepIndex < res.steps.length - 1) {\n      state.animStepIndex += 1;\n      $("step-counter").textContent = `Bước ${state.animStepIndex + 1}/${res.steps.length}`;\n      renderAllVisuals();\n    } else {\n      clearInterval(state.animTimer);\n      $("step-counter").textContent = `Hoàn tất (${res.steps.length}/${res.steps.length})`;\n    }\n  }, 550);\n}\n\n/* ========================================================================\n   SVG TOPOLOGY RENDERERS (All 5 Distributed Naming Topologies)\n   ======================================================================== */\nfunction svgEl(tag, attrs = {}, text = null) {\n  const ns = "http://www.w3.org/2000/svg";\n  const el = document.createElementNS(ns, tag);\n  for (const [k, v] of Object.entries(attrs)) {\n    el.setAttribute(k, String(v));\n  }\n  if (text !== null) el.textContent = text;\n  return el;\n}\n\nfunction appendDefs(svg) {\n  const defs = svgEl("defs");\n  const markers = [\n    ["arrow-muted", "#64748B"],\n    ["arrow-amber", "#F59E0B"],\n    ["arrow-green", "#22C55E"],\n    ["arrow-sky", "#38BDF8"],\n    ["arrow-violet", "#A78BFA"],\n    ["arrow-teal", "#2DD4BF"],\n  ];\n  markers.forEach(([id, color]) => {\n    const m = svgEl("marker", {\n      id,\n      viewBox: "0 0 10 10",\n      refX: 8,\n      refY: 5,\n      markerWidth: 6,\n      markerHeight: 6,\n      orient: "auto-start-reverse",\n    });\n    m.appendChild(svgEl("path", { d: "M 0 1 L 10 5 L 0 9 z", fill: color }));\n    defs.appendChild(m);\n  });\n  svg.appendChild(defs);\n}\n\nfunction getVisibleSteps() {\n  const res = state.activeResult;\n  if (!res) return [];\n  const viewMatches =\n    res.method_key === state.activeView ||\n    (state.activeView === "broadcast" && res.method_key === "multicast");\n  if (!viewMatches) return [];\n  if (state.animStepIndex === -1) return res.steps;\n  return res.steps.slice(0, state.animStepIndex + 1);\n}\n\nfunction drawCurvedEdge(svg, p1, p2, color, markerId, curveOffset = 0, dashed = false, label = "") {\n  const dx = p2.x - p1.x;\n  const dy = p2.y - p1.y;\n  const len = Math.hypot(dx, dy) || 1;\n  const ux = dx / len;\n  const uy = dy / len;\n  const rStart = p1.r || 32;\n  const rEnd = p2.r || 32;\n  const sx = p1.x + ux * (rStart + 4);\n  const sy = p1.y + uy * (rStart + 4);\n  const ex = p2.x - ux * (rEnd + 8);\n  const ey = p2.y - uy * (rEnd + 8);\n  const mx = (sx + ex) / 2 - uy * curveOffset;\n  const my = (sy + ey) / 2 + ux * curveOffset;\n\n  svg.appendChild(\n    svgEl("path", {\n      d: `M ${sx} ${sy} Q ${mx} ${my} ${ex} ${ey}`,\n      fill: "none",\n      stroke: color,\n      "stroke-width": dashed ? 2 : 2.8,\n      "stroke-dasharray": dashed ? "6 4" : "none",\n      "marker-end": `url(#${markerId})`,\n    })\n  );\n\n  if (label) {\n    const lx = (sx + 2 * mx + ex) / 4;\n    const ly = (sy + 2 * my + ey) / 4 - 6;\n    const pillW = Math.max(46, label.length * 7.2 + 12);\n    svg.appendChild(\n      svgEl("rect", {\n        x: lx - pillW / 2,\n        y: ly - 10,\n        width: pillW,\n        height: 18,\n        rx: 5,\n        fill: "#0F172A",\n        stroke: color,\n        "stroke-width": 1,\n      })\n    );\n    svg.appendChild(\n      svgEl(\n        "text",\n        {\n          x: lx,\n          y: ly + 3,\n          "text-anchor": "middle",\n          fill: color,\n          "font-family": "Fira Code, monospace",\n          "font-size": 10.5,\n          "font-weight": 600,\n        },\n        label\n      )\n    );\n  }\n}\n\nfunction drawNetworkNode(svg, pos, nodeId, carsAtNode, highlightState, subLabel = "") {\n  const strokeColor =\n    highlightState === "found"\n      ? "#22C55E"\n      : highlightState === "active"\n      ? "#F59E0B"\n      : highlightState === "visited"\n      ? "#38BDF8"\n      : "#475569";\n\n  const fillColor =\n    highlightState === "found"\n      ? "rgba(34, 197, 94, 0.22)"\n      : highlightState === "active"\n      ? "rgba(245, 158, 11, 0.2)"\n      : "#1E293B";\n\n  if (highlightState === "found" || highlightState === "active") {\n    svg.appendChild(\n      svgEl("circle", {\n        cx: pos.x,\n        cy: pos.y,\n        r: pos.r + 7,\n        fill: "none",\n        stroke: strokeColor,\n        "stroke-opacity": 0.45,\n        "stroke-width": 2,\n      })\n    );\n  }\n\n  svg.appendChild(\n    svgEl("circle", {\n      cx: pos.x,\n      cy: pos.y,\n      r: pos.r,\n      fill: fillColor,\n      stroke: strokeColor,\n      "stroke-width": 2.4,\n    })\n  );\n\n  svg.appendChild(\n    svgEl(\n      "text",\n      {\n        x: pos.x,\n        y: pos.y - 3,\n        "text-anchor": "middle",\n        fill: "#F8FAFC",\n        "font-family": "Fira Code, monospace",\n        "font-size": 15,\n        "font-weight": 700,\n      },\n      `N${nodeId}`\n    )\n  );\n\n  svg.appendChild(\n    svgEl(\n      "text",\n      {\n        x: pos.x,\n        y: pos.y + 14,\n        "text-anchor": "middle",\n        fill: "#94A3B8",\n        "font-family": "Fira Sans, sans-serif",\n        "font-size": 11,\n      },\n      subLabel || `Nút ${nodeId}`\n    )\n  );\n\n  // Car badges underneath\n  if (carsAtNode && carsAtNode.length > 0) {\n    carsAtNode.forEach((cid, i) => {\n      const isTarget = cid === state.selectedCarId;\n      const by = pos.y + pos.r + 14 + i * 20;\n      svg.appendChild(\n        svgEl("rect", {\n          x: pos.x - 32,\n          y: by - 10,\n          width: 64,\n          height: 17,\n          rx: 8,\n          fill: isTarget ? "#22C55E" : "#272F42",\n          stroke: isTarget ? "#22C55E" : "#475569",\n          "stroke-width": 1,\n        })\n      );\n      svg.appendChild(\n        svgEl(\n          "text",\n          {\n            x: pos.x,\n            y: by + 2,\n            "text-anchor": "middle",\n            fill: isTarget ? "#0F172A" : "#E2E8F0",\n            "font-family": "Fira Code, monospace",\n            "font-size": 10.5,\n            "font-weight": 700,\n          },\n          cid\n        )\n      );\n    });\n  }\n}\n\nfunction getNodeHighlight(nodeStr, visibleSteps) {\n  let status = "idle";\n  visibleSteps.forEach((s, i) => {\n    if (s.node === nodeStr) {\n      if (s.action === "found") status = "found";\n      else if (i === visibleSteps.length - 1) status = "active";\n      else if (status !== "found") status = "visited";\n    }\n  });\n  return status;\n}\n\nfunction renderTopology() {\n  const svg = $("topology-svg");\n  svg.innerHTML = "";\n  if (!state.network) return;\n  appendDefs(svg);\n\n  const view = state.activeView;\n  if (view === "chord") renderChordView(svg);\n  else if (view === "hierarchical") renderHierarchicalView(svg);\n  else if (view === "forwarding") renderForwardingView(svg);\n  else if (view === "home_based") renderHomeBasedView(svg);\n  else renderBroadcastMulticastView(svg);\n}\n\nfunction renderBroadcastMulticastView(svg) {\n  const net = state.network;\n  const steps = getVisibleSteps();\n  const pos = {\n    3: { x: 165, y: 155, r: 34 },\n    9: { x: 340, y: 155, r: 34 },\n    17: { x: 525, y: 155, r: 34 },\n    25: { x: 700, y: 155, r: 34 },\n  };\n\n  // Shaded Multicast Group Boxes\n  svg.appendChild(\n    svgEl("rect", {\n      x: 75,\n      y: 42,\n      width: 355,\n      height: 270,\n      rx: 14,\n      fill: "rgba(56, 189, 248, 0.06)",\n      stroke: "rgba(56, 189, 248, 0.35)",\n      "stroke-dasharray": "6 4",\n    })\n  );\n  svg.appendChild(\n    svgEl(\n      "text",\n      {\n        x: 92,\n        y: 66,\n        fill: "#38BDF8",\n        "font-family": "Fira Code, monospace",\n        "font-size": 12,\n        "font-weight": 600,\n      },\n      "NHÓM MULTICAST A · MIỀN BẮC (3, 9)"\n    )\n  );\n\n  svg.appendChild(\n    svgEl("rect", {\n      x: 450,\n      y: 42,\n      width: 340,\n      height: 270,\n      rx: 14,\n      fill: "rgba(45, 212, 191, 0.06)",\n      stroke: "rgba(45, 212, 191, 0.35)",\n      "stroke-dasharray": "6 4",\n    })\n  );\n  svg.appendChild(\n    svgEl(\n      "text",\n      {\n        x: 468,\n        y: 66,\n        fill: "#2DD4BF",\n        "font-family": "Fira Code, monospace",\n        "font-size": 12,\n        "font-weight": 600,\n      },\n      "NHÓM MULTICAST B · MIỀN NAM (17, 25)"\n    )\n  );\n\n  // Draw active query rays\n  steps.forEach((s) => {\n    if (s.from_node && pos[Number(s.from_node)] && pos[Number(s.node)]) {\n      const isHit = s.action === "found";\n      drawCurvedEdge(\n        svg,\n        pos[Number(s.from_node)],\n        pos[Number(s.node)],\n        isHit ? "#22C55E" : "#38BDF8",\n        isHit ? "arrow-green" : "arrow-sky",\n        -48,\n        !isHit,\n        `#${s.hop}`\n      );\n    }\n  });\n\n  net.nodes.forEach((nid) => {\n    drawNetworkNode(\n      svg,\n      pos[nid],\n      nid,\n      net.node_cars[String(nid)],\n      getNodeHighlight(String(nid), steps)\n    );\n  });\n}\n\nfunction renderForwardingView(svg) {\n  const net = state.network;\n  const car = getSelectedCar();\n  const steps = getVisibleSteps();\n  const pos = {\n    3: { x: 120, y: 155, r: 34 },\n    9: { x: 330, y: 155, r: 34 },\n    17: { x: 540, y: 155, r: 34 },\n    25: { x: 750, y: 155, r: 34 },\n  };\n\n  svg.appendChild(\n    svgEl(\n      "text",\n      {\n        x: 24,\n        y: 30,\n        fill: "#94A3B8",\n        "font-family": "Fira Sans, sans-serif",\n        "font-size": 13,\n      },\n      `Chuỗi con trỏ chuyển tiếp (Forwarding Pointers) của ${car ? car.car_id : ""}:`\n    )\n  );\n\n  // Show stored forwarding pointers for selected car\n  if (car) {\n    net.nodes.forEach((nid) => {\n      const target = net.forwarding_tables[String(nid)][car.car_id];\n      if (target !== undefined) {\n        const isAdjacent = Math.abs(net.nodes.indexOf(nid) - net.nodes.indexOf(target)) === 1;\n        const curve = isAdjacent ? -22 : -72;\n        drawCurvedEdge(\n          svg,\n          pos[nid],\n          pos[target],\n          "#64748B",\n          "arrow-muted",\n          curve,\n          true,\n          `ptr→${target}`\n        );\n      }\n    });\n  }\n\n  // Highlight followed lookup hops\n  steps.forEach((s) => {\n    if (s.from_node && pos[Number(s.from_node)] && pos[Number(s.node)]) {\n      const isHit = s.action === "found";\n      drawCurvedEdge(\n        svg,\n        pos[Number(s.from_node)],\n        pos[Number(s.node)],\n        isHit ? "#22C55E" : "#F59E0B",\n        isHit ? "arrow-green" : "arrow-amber",\n        38,\n        false,\n        `Bước ${s.hop}`\n      );\n    }\n  });\n\n  net.nodes.forEach((nid) => {\n    drawNetworkNode(\n      svg,\n      pos[nid],\n      nid,\n      net.node_cars[String(nid)],\n      getNodeHighlight(String(nid), steps)\n    );\n  });\n}\n\nfunction renderHomeBasedView(svg) {\n  const net = state.network;\n  const car = getSelectedCar();\n  const steps = getVisibleSteps();\n  const pos = {\n    3: { x: 140, y: 155, r: 35 },\n    9: { x: 350, y: 155, r: 35 },\n    17: { x: 550, y: 155, r: 35 },\n    25: { x: 740, y: 155, r: 35 },\n  };\n\n  svg.appendChild(\n    svgEl(\n      "text",\n      {\n        x: 24,\n        y: 30,\n        fill: "#94A3B8",\n        "font-family": "Fira Sans, sans-serif",\n        "font-size": 13,\n      },\n      car\n        ? `Home-based: ${car.car_id} có Home Agent tại Nút ${car.home_node} → Care-of hiện tại: Nút ${car.current_node} (${car.access_address})`\n        : "Home-based Location Service"\n    )\n  );\n\n  // Dashed care-of registration link from current node to home node\n  if (car && car.home_node !== car.current_node) {\n    drawCurvedEdge(\n      svg,\n      pos[car.current_node],\n      pos[car.home_node],\n      "#64748B",\n      "arrow-muted",\n      -70,\n      true,\n      "Đăng ký Care-of"\n    );\n  }\n\n  // Lookup hops\n  steps.forEach((s) => {\n    if (s.from_node && pos[Number(s.from_node)] && pos[Number(s.node)]) {\n      const isHit = s.action === "found";\n      drawCurvedEdge(\n        svg,\n        pos[Number(s.from_node)],\n        pos[Number(s.node)],\n        isHit ? "#22C55E" : "#38BDF8",\n        isHit ? "arrow-green" : "arrow-sky",\n        55,\n        false,\n        `Bước ${s.hop}`\n      );\n    }\n  });\n\n  net.nodes.forEach((nid) => {\n    const isHome = car && car.home_node === nid;\n    drawNetworkNode(\n      svg,\n      pos[nid],\n      nid,\n      net.node_cars[String(nid)],\n      getNodeHighlight(String(nid), steps),\n      isHome ? "HOME AGENT" : `Nút ${nid}`\n    );\n  });\n}\n\nfunction renderChordView(svg) {\n  const net = state.network;\n  const car = getSelectedCar();\n  const steps = getVisibleSteps();\n  const cx = 310;\n  const cy = 180;\n  const R = 128;\n\n  // Main Chord Ring circle\n  svg.appendChild(\n    svgEl("circle", {\n      cx,\n      cy,\n      r: R,\n      fill: "none",\n      stroke: "#334155",\n      "stroke-width": 3,\n    })\n  );\n\n  // 32 tick marks around the 5-bit identifier circle (0..31)\n  for (let k = 0; k < 32; k++) {\n    const angle = (-Math.PI / 2) + (k / 32) * Math.PI * 2;\n    const x1 = cx + Math.cos(angle) * (R - 5);\n    const y1 = cy + Math.sin(angle) * (R - 5);\n    const x2 = cx + Math.cos(angle) * (R + 5);\n    const y2 = cy + Math.sin(angle) * (R + 5);\n    svg.appendChild(\n      svgEl("line", {\n        x1,\n        y1,\n        x2,\n        y2,\n        stroke: k % 4 === 0 ? "#64748B" : "#334155",\n        "stroke-width": k % 4 === 0 ? 1.8 : 1,\n      })\n    );\n    if (k % 4 === 0) {\n      const tx = cx + Math.cos(angle) * (R + 18);\n      const ty = cy + Math.sin(angle) * (R + 18) + 4;\n      svg.appendChild(\n        svgEl(\n          "text",\n          {\n            x: tx,\n            y: ty,\n            "text-anchor": "middle",\n            fill: "#64748B",\n            "font-family": "Fira Code, monospace",\n            "font-size": 10,\n          },\n          String(k)\n        )\n      );\n    }\n  }\n\n  // Node positions on the ring\n  const nodePos = {};\n  net.nodes.forEach((nid) => {\n    const angle = (-Math.PI / 2) + (nid / 32) * Math.PI * 2;\n    nodePos[nid] = {\n      x: cx + Math.cos(angle) * R,\n      y: cy + Math.sin(angle) * R,\n      r: 24,\n    };\n  });\n\n  // Base clockwise Successor arrows (3->9->17->25->3)\n  net.nodes.forEach((nid, i) => {\n    const nxt = net.nodes[(i + 1) % net.nodes.length];\n    drawCurvedEdge(svg, nodePos[nid], nodePos[nxt], "#475569", "arrow-muted", 16, true, "");\n  });\n\n  // Hash Key marker for selected car\n  if (car) {\n    const kAngle = (-Math.PI / 2) + (car.chord_key / 32) * Math.PI * 2;\n    const kx = cx + Math.cos(kAngle) * R;\n    const ky = cy + Math.sin(kAngle) * R;\n    svg.appendChild(\n      svgEl("circle", {\n        cx: kx,\n        cy: ky,\n        r: 7,\n        fill: "#A78BFA",\n        stroke: "#0F172A",\n        "stroke-width": 2,\n      })\n    );\n    const lx = cx + Math.cos(kAngle) * (R - 26);\n    const ly = cy + Math.sin(kAngle) * (R - 26) + 3;\n    svg.appendChild(\n      svgEl(\n        "text",\n        {\n          x: lx,\n          y: ly,\n          "text-anchor": "middle",\n          fill: "#C4B5FD",\n          "font-family": "Fira Code, monospace",\n          "font-size": 11,\n          "font-weight": 700,\n        },\n        `k=${car.chord_key}`\n      )\n    );\n  }\n\n  // Highlight active Chord lookup hops\n  steps.forEach((s) => {\n    if (s.from_node && nodePos[Number(s.from_node)] && nodePos[Number(s.node)]) {\n      const isHit = s.action === "found";\n      drawCurvedEdge(\n        svg,\n        nodePos[Number(s.from_node)],\n        nodePos[Number(s.node)],\n        isHit ? "#22C55E" : "#A78BFA",\n        isHit ? "arrow-green" : "arrow-violet",\n        -18,\n        false,\n        `#${s.hop}`\n      );\n    }\n  });\n\n  // Draw Chord ring nodes\n  net.nodes.forEach((nid) => {\n    const p = nodePos[nid];\n    const hl = getNodeHighlight(String(nid), steps);\n    const isOwner = car && car.chord_owner === nid;\n    const stroke =\n      hl === "found" ? "#22C55E" : hl === "active" ? "#F59E0B" : isOwner ? "#A78BFA" : "#64748B";\n    svg.appendChild(\n      svgEl("circle", {\n        cx: p.x,\n        cy: p.y,\n        r: p.r,\n        fill: hl === "found" ? "rgba(34,197,94,0.24)" : "#1E293B",\n        stroke,\n        "stroke-width": 2.6,\n      })\n    );\n    svg.appendChild(\n      svgEl(\n        "text",\n        {\n          x: p.x,\n          y: p.y + 5,\n          "text-anchor": "middle",\n          fill: "#F8FAFC",\n          "font-family": "Fira Code, monospace",\n          "font-size": 14,\n          "font-weight": 700,\n        },\n        String(nid)\n      )\n    );\n  });\n\n  // Center ring label\n  svg.appendChild(\n    svgEl(\n      "text",\n      {\n        x: cx,\n        y: cy - 6,\n        "text-anchor": "middle",\n        fill: "#F8FAFC",\n        "font-family": "Fira Code, monospace",\n        "font-size": 13,\n        "font-weight": 700,\n      },\n      "Vòng Chord"\n    )\n  );\n  svg.appendChild(\n    svgEl(\n      "text",\n      {\n        x: cx,\n        y: cy + 13,\n        "text-anchor": "middle",\n        fill: "#94A3B8",\n        "font-family": "Fira Code, monospace",\n        "font-size": 11,\n      },\n      "m = 5 (0..31)"\n    )\n  );\n\n  // Right Info Card inside SVG: Key Mapping Table\n  svg.appendChild(\n    svgEl("rect", {\n      x: 520,\n      y: 34,\n      width: 312,\n      height: 292,\n      rx: 10,\n      fill: "#1B2336",\n      stroke: "#2D3B52",\n    })\n  );\n  svg.appendChild(\n    svgEl(\n      "text",\n      {\n        x: 538,\n        y: 60,\n        fill: "#C4B5FD",\n        "font-family": "Fira Code, monospace",\n        "font-size": 12,\n        "font-weight": 700,\n      },\n      "BẢNG ÁNH XẠ KHÓA DHT (SHA-256 % 32)"\n    )\n  );\n\n  const ranges = [\n    ["Nút 3", "(25, 3] → k ∈ {26..31, 0..3}"],\n    ["Nút 9", "(3, 9]  → k ∈ {4..9}"],\n    ["Nút 17", "(9, 17] → k ∈ {10..17}"],\n    ["Nút 25", "(17,25] → k ∈ {18..25}"],\n  ];\n  ranges.forEach(([n, rng], idx) => {\n    svg.appendChild(\n      svgEl(\n        "text",\n        {\n          x: 538,\n          y: 86 + idx * 20,\n          fill: "#94A3B8",\n          "font-family": "Fira Code, monospace",\n          "font-size": 11,\n        },\n        `${n.padEnd(7)} ${rng}`\n      )\n    );\n  });\n\n  svg.appendChild(\n    svgEl("line", { x1: 538, y1: 172, x2: 814, y2: 172, stroke: "#2D3B52" })\n  );\n\n  net.cars.slice(0, 6).forEach((c, idx) => {\n    const isSel = car && c.car_id === car.car_id;\n    svg.appendChild(\n      svgEl(\n        "text",\n        {\n          x: 538,\n          y: 196 + idx * 22,\n          fill: isSel ? "#22C55E" : "#E2E8F0",\n          "font-family": "Fira Code, monospace",\n          "font-size": 11.5,\n          "font-weight": isSel ? 700 : 400,\n        },\n        `${c.car_id}: k=${String(c.chord_key).padStart(2, "0")} → succ=${String(c.chord_owner).padEnd(2)} (xe@N${c.current_node})`\n      )\n    );\n  });\n}\n\nfunction renderHierarchicalView(svg) {\n  const net = state.network;\n  const car = getSelectedCar();\n  const steps = getVisibleSteps();\n\n  const treePos = {\n    R: { x: 430, y: 58, r: 28, type: "directory", label: "Toàn mạng" },\n    D1: { x: 245, y: 158, r: 26, type: "directory", label: "Miền Bắc" },\n    D2: { x: 615, y: 158, r: 26, type: "directory", label: "Miền Nam" },\n    "3": { x: 145, y: 268, r: 30, type: "network", label: "Nút 3" },\n    "9": { x: 345, y: 268, r: 30, type: "network", label: "Nút 9" },\n    "17": { x: 515, y: 268, r: 30, type: "network", label: "Nút 17" },\n    "25": { x: 715, y: 268, r: 30, type: "network", label: "Nút 25" },\n  };\n\n  // Static tree links\n  const edges = [\n    ["R", "D1"],\n    ["R", "D2"],\n    ["D1", "3"],\n    ["D1", "9"],\n    ["D2", "17"],\n    ["D2", "25"],\n  ];\n  edges.forEach(([a, b]) => {\n    svg.appendChild(\n      svgEl("line", {\n        x1: treePos[a].x,\n        y1: treePos[a].y,\n        x2: treePos[b].x,\n        y2: treePos[b].y,\n        stroke: "#334155",\n        "stroke-width": 2,\n      })\n    );\n  });\n\n  // Animated search steps along tree\n  steps.forEach((s) => {\n    if (s.from_node && treePos[s.from_node] && treePos[s.node]) {\n      const isHit = s.action === "found";\n      const color = isHit ? "#22C55E" : s.action === "ascend" ? "#F59E0B" : "#2DD4BF";\n      const marker = isHit ? "arrow-green" : s.action === "ascend" ? "arrow-amber" : "arrow-teal";\n      drawCurvedEdge(\n        svg,\n        treePos[s.from_node],\n        treePos[s.node],\n        color,\n        marker,\n        s.action === "ascend" ? -26 : 26,\n        false,\n        `#${s.hop}`\n      );\n    }\n  });\n\n  // Draw directory nodes R, D1, D2\n  ["R", "D1", "D2"].forEach((id) => {\n    const p = treePos[id];\n    const hl = getNodeHighlight(id, steps);\n    const ptr = car ? net.hierarchy.records[id][car.car_id] : null;\n    const stroke =\n      hl === "active" ? "#F59E0B" : hl === "visited" ? "#2DD4BF" : "#2DD4BF";\n    svg.appendChild(\n      svgEl("rect", {\n        x: p.x - 56,\n        y: p.y - 24,\n        width: 112,\n        height: 48,\n        rx: 10,\n        fill: hl === "active" ? "rgba(245,158,11,0.22)" : "#132E35",\n        stroke,\n        "stroke-width": hl !== "idle" ? 2.6 : 1.6,\n      })\n    );\n    svg.appendChild(\n      svgEl(\n        "text",\n        {\n          x: p.x,\n          y: p.y - 3,\n          "text-anchor": "middle",\n          fill: "#F8FAFC",\n          "font-family": "Fira Code, monospace",\n          "font-size": 13,\n          "font-weight": 700,\n        },\n        `${id} (${p.label})`\n      )\n    );\n    svg.appendChild(\n      svgEl(\n        "text",\n        {\n          x: p.x,\n          y: p.y + 15,\n          "text-anchor": "middle",\n          fill: ptr ? "#22C55E" : "#94A3B8",\n          "font-family": "Fira Code, monospace",\n          "font-size": 10.5,\n        },\n        ptr ? `${car.car_id} → ${ptr}` : "Không giữ bản ghi"\n      )\n    );\n  });\n\n  // Draw leaf network nodes\n  net.nodes.forEach((nid) => {\n    const key = String(nid);\n    drawNetworkNode(\n      svg,\n      treePos[key],\n      nid,\n      net.node_cars[key],\n      getNodeHighlight(key, steps)\n    );\n  });\n}\n\nfunction renderAllVisuals() {\n  renderTrace();\n  renderComparisonChart();\n  renderTopology();\n}\n\nfunction renderAll() {\n  renderFleetAndControls();\n  renderAllVisuals();\n}\n\n/* ========================================================================\n   ACTIONS & EVENT WIRING\n   ======================================================================== */\nasync function loadState() {\n  state.network = await api("/api/state");\n  renderAll();\n}\n\nasync function runCompare(overrideStartNode = null) {\n  try {\n    if (overrideStartNode !== null) {\n      $("start-node-select").value = String(overrideStartNode);\n    }\n    const carId = $("search-car-select").value;\n    const startNode = Number($("start-node-select").value);\n    const group = $("multicast-group-select").value;\n    state.selectedCarId = carId;\n\n    const data = await api("/api/compare", "POST", {\n      car_id: carId,\n      start_node: startNode,\n      group,\n    });\n    state.network = data.state;\n    state.comparisonResults = data.results;\n    const chosenKey = $("method-select").value;\n    const match =\n      data.results.find((r) => r.method_key === chosenKey) || data.results[0];\n    renderFleetAndControls();\n    selectResultAndAnimate(match);\n  } catch (err) {\n    showToast(err.message, true);\n  }\n}\n\nasync function runSingleSearch() {\n  try {\n    const carId = $("search-car-select").value;\n    const startNode = Number($("start-node-select").value);\n    const method = $("method-select").value;\n    const group = $("multicast-group-select").value;\n    state.selectedCarId = carId;\n\n    const data = await api("/api/search", "POST", {\n      car_id: carId,\n      start_node: startNode,\n      method,\n      group,\n    });\n    state.network = data.state;\n    renderFleetAndControls();\n    selectResultAndAnimate(data.result);\n  } catch (err) {\n    showToast(err.message, true);\n  }\n}\n\nasync function runDemoYC3() {\n  try {\n    const startNode = Number($("start-node-select").value);\n    const data = await api("/api/demo", "POST", { start_node: startNode });\n    state.network = data.state;\n    state.selectedCarId = data.car_id;\n    state.comparisonResults = data.results;\n    const preferred =\n      data.results.find((r) => r.method_key === "forwarding") || data.results[0];\n    renderFleetAndControls();\n    selectResultAndAnimate(preferred);\n    showToast(\n      `Hoàn tất Thực nghiệm YC3: ${data.car_id} đã di chuyển 3 → 9 → 17 → 25 và so sánh cả 5 phương pháp từ Nút ${startNode}.`\n    );\n  } catch (err) {\n    showToast(err.message, true);\n  }\n}\n\nfunction bindEvents() {\n  $("btn-run-demo").addEventListener("click", runDemoYC3);\n  $("btn-compare-all").addEventListener("click", () => runCompare());\n  $("btn-search-single").addEventListener("click", runSingleSearch);\n  $("btn-replay").addEventListener("click", startPlayback);\n\n  $("btn-reset").addEventListener("click", async () => {\n    try {\n      const data = await api("/api/reset", "POST", {});\n      state.network = data.state;\n      state.selectedCarId = "CAR-01";\n      state.comparisonResults = [];\n      state.activeResult = null;\n      state.animStepIndex = -1;\n      clearInterval(state.animTimer);\n      $("step-counter").textContent = "Sẵn sàng";\n      renderAll();\n      showToast("Đã khôi phục dữ liệu mặc định (5 ô tô trên 4 nút 3, 9, 17, 25).");\n    } catch (err) {\n      showToast(err.message, true);\n    }\n  });\n\n  $("btn-toggle-add").addEventListener("click", () => {\n    const form = $("add-car-form");\n    const open = form.hidden;\n    form.hidden = !open;\n    $("btn-toggle-add").setAttribute("aria-expanded", String(open));\n  });\n\n  $("add-car-form").addEventListener("submit", async (e) => {\n    e.preventDefault();\n    try {\n      const payload = {\n        car_id: $("new-car-id").value.trim(),\n        model: $("new-car-model").value.trim(),\n        node_id: Number($("new-car-node").value),\n        home_node: Number($("new-car-home").value),\n      };\n      const data = await api("/api/cars", "POST", payload);\n      state.network = data.state;\n      state.selectedCarId = data.car.car_id;\n      e.target.reset();\n      e.target.hidden = true;\n      $("btn-toggle-add").setAttribute("aria-expanded", "false");\n      renderAll();\n      showToast(`Đã thêm ${data.car.car_id} tại Nút ${data.car.current_node} (${data.car.access_address}).`);\n    } catch (err) {\n      showToast(err.message, true);\n    }\n  });\n\n  document.querySelectorAll("[data-move-node]").forEach((btn) => {\n    btn.addEventListener("click", async () => {\n      const car = getSelectedCar();\n      if (!car) return;\n      const targetNode = Number(btn.dataset.moveNode);\n      try {\n        const data = await api("/api/move", "POST", {\n          car_id: car.car_id,\n          target_node: targetNode,\n        });\n        state.network = data.state;\n        renderAll();\n        showToast(\n          `${data.event.car_id}: Nút ${data.event.from_node} → Nút ${data.event.to_node} (IP mới: ${data.event.new_address}).`\n        );\n        if (state.comparisonResults.length > 0) {\n          runCompare();\n        }\n      } catch (err) {\n        showToast(err.message, true);\n      }\n    });\n  });\n\n  $("search-car-select").addEventListener("change", (e) => {\n    state.selectedCarId = e.target.value;\n    renderAll();\n  });\n\n  $("btn-origin-3").addEventListener("click", () => runCompare(3));\n  $("btn-origin-17").addEventListener("click", () => runCompare(17));\n\n  document.querySelectorAll(".tab").forEach((tab) => {\n    tab.addEventListener("click", () => {\n      const view = tab.dataset.view;\n      setActiveTab(view);\n      const match = state.comparisonResults.find(\n        (r) => r.method_key === view || (view === "broadcast" && r.method_key === "multicast")\n      );\n      if (match) {\n        state.activeResult = match;\n        $("method-select").value = match.method_key;\n        startPlayback();\n      } else {\n        renderTopology();\n      }\n    });\n  });\n}\n\nwindow.addEventListener("DOMContentLoaded", async () => {\n  bindEvents();\n  await loadState();\n});\n'

EMBEDDED_STATIC_FILES: dict[str, tuple[str, bytes]] = {
    "/": ("text/html; charset=utf-8", WEB_INDEX_HTML.encode("utf-8")),
    "/index.html": ("text/html; charset=utf-8", WEB_INDEX_HTML.encode("utf-8")),
    "/styles.css": ("text/css; charset=utf-8", WEB_STYLES_CSS.encode("utf-8")),
    "/app.js": ("application/javascript; charset=utf-8", WEB_APP_JS.encode("utf-8")),
}


class SimulatorState:
    """Thread-safe holder for the active ConnectedCarNetwork instance."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.net = ConnectedCarNetwork.create_default()

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return self.net.to_dict()

    def reset(self) -> dict[str, Any]:
        with self._lock:
            self.net = ConnectedCarNetwork.create_default()
            return self.net.to_dict()

    def add_car(
        self, car_id: str, model: str, node_id: int, home_node: int | None
    ) -> dict[str, Any]:
        with self._lock:
            car = self.net.add_car(car_id, model, node_id, home_node=home_node)
            return {"car": car.to_dict(), "state": self.net.to_dict()}

    def move_car(self, car_id: str, target_node: int) -> dict[str, Any]:
        with self._lock:
            ev = self.net.move_car(car_id, target_node)
            return {"event": ev.to_dict(), "state": self.net.to_dict()}

    def search(
        self, car_id: str, start_node: int, method: str, group: str = "target"
    ) -> dict[str, Any]:
        with self._lock:
            res = search_by_method(
                self.net, method, car_id, start_node, group=group
            )
            return {"result": res.to_dict(), "state": self.net.to_dict()}

    def compare(
        self, car_id: str, start_node: int, multicast_group: str = "target"
    ) -> dict[str, Any]:
        with self._lock:
            results = [
                r.to_dict()
                for r in compare_all_methods(
                    self.net,
                    car_id,
                    start_node,
                    multicast_group=multicast_group,
                )
            ]
            return {"results": results, "state": self.net.to_dict()}

    def run_demo(
        self,
        car_id: str = "CAR-01",
        route: tuple[int, ...] = (9, 17, 25),
        start_node: int = 3,
    ) -> dict[str, Any]:
        with self._lock:
            self.net = ConnectedCarNetwork.create_default()
            car = self.net.get_car(car_id)
            full_route = [car.current_node]
            moves = []
            for target in route:
                ev = self.net.move_car(car_id, target)
                moves.append(ev.to_dict())
                full_route.append(target)

            results = [
                r.to_dict()
                for r in compare_all_methods(self.net, car_id, start_node)
            ]
            locality_results = [
                r.to_dict() for r in compare_all_methods(self.net, car_id, 17)
            ]
            return {
                "car_id": car_id,
                "route": full_route,
                "moves": moves,
                "start_node": start_node,
                "results": results,
                "locality_results": locality_results,
                "state": self.net.to_dict(),
            }


def _make_handler(state: SimulatorState):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def _send_json(self, status: int, payload: dict[str, Any]) -> None:
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def _read_json(self) -> dict[str, Any]:
            length = int(self.headers.get("Content-Length", "0"))
            if length == 0:
                return {}
            raw = self.rfile.read(length).decode("utf-8")
            return json.loads(raw) if raw.strip() else {}

        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            if parsed.path == "/api/state":
                self._send_json(HTTPStatus.OK, state.snapshot())
                return
            static = EMBEDDED_STATIC_FILES.get(parsed.path or "/")
            if static is not None:
                mime, data = static
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", mime)
                self.send_header("Content-Length", str(len(data)))
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                self.wfile.write(data)
                return
            self.send_error(HTTPStatus.NOT_FOUND, "Not Found")

        def do_POST(self) -> None:
            parsed = urlparse(self.path)
            try:
                body = self._read_json()
                if parsed.path == "/api/reset":
                    self._send_json(HTTPStatus.OK, {"state": state.reset()})
                elif parsed.path == "/api/cars":
                    car_id = str(body.get("car_id", ""))
                    model = str(body.get("model", "Connected Car"))
                    node_id = int(body["node_id"])
                    home_raw = body.get("home_node")
                    home_node = int(home_raw) if home_raw not in (None, "") else None
                    data = state.add_car(car_id, model, node_id, home_node)
                    self._send_json(HTTPStatus.CREATED, data)
                elif parsed.path == "/api/move":
                    car_id = str(body["car_id"]).strip().upper()
                    target_node = int(body["target_node"])
                    data = state.move_car(car_id, target_node)
                    self._send_json(HTTPStatus.OK, data)
                elif parsed.path == "/api/search":
                    car_id = str(body["car_id"]).strip().upper()
                    start_node = int(body["start_node"])
                    method = str(body["method"])
                    group = str(body.get("group", "target"))
                    data = state.search(car_id, start_node, method, group=group)
                    self._send_json(HTTPStatus.OK, data)
                elif parsed.path == "/api/compare":
                    car_id = str(body["car_id"]).strip().upper()
                    start_node = int(body["start_node"])
                    group = str(body.get("group", "target"))
                    data = state.compare(car_id, start_node, multicast_group=group)
                    self._send_json(HTTPStatus.OK, data)
                elif parsed.path == "/api/demo":
                    start_node = int(body.get("start_node", 3))
                    data = state.run_demo(start_node=start_node)
                    self._send_json(HTTPStatus.OK, data)
                else:
                    self._send_json(
                        HTTPStatus.NOT_FOUND, {"error": "Endpoint không tồn tại."}
                    )
            except (ValueError, KeyError, TypeError, json.JSONDecodeError) as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})

    return Handler


def create_server(host: str = "127.0.0.1", port: int = 8765) -> ThreadingHTTPServer:
    state = SimulatorState()
    return ThreadingHTTPServer((host, port), _make_handler(state))


def run_server(host: str = "127.0.0.1", port: int = 8765) -> None:
    server = create_server(host=host, port=port)
    print(f"Connected Car Locator Web UI đang chạy tại: http://{host}:{port}")
    print("Nhấn Ctrl+C để dừng server.")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nĐã dừng server.")
    finally:
        server.server_close()


# =============================================================================
# 7. BUILT-IN SELF-TESTS (--test)
# =============================================================================
class _BuiltInTests(unittest.TestCase):
    def setUp(self) -> None:
        self.net = ConnectedCarNetwork.create_default()
        self.net.move_car("CAR-01", 9)
        self.net.move_car("CAR-01", 17)
        self.net.move_car("CAR-01", 25)

    def test_topology_and_mobility(self) -> None:
        self.assertEqual(NODE_IDS, (3, 9, 17, 25))
        self.assertGreaterEqual(len(self.net.cars), 4)
        self.assertEqual(self.net.get_car("CAR-01").current_node, 25)
        self.assertTrue(self.net.get_car("CAR-01").access_address.startswith("10.0.25."))

    def test_all_five_locators_from_node_3_and_17(self) -> None:
        self.assertEqual(search_broadcast(self.net, "CAR-01", 3).contacted_nodes, 4)
        self.assertEqual(search_multicast(self.net, "CAR-01", 3, group="target").contacted_nodes, 2)
        self.assertEqual(search_forwarding_pointers(self.net, "CAR-01", 3).contacted_nodes, 4)
        self.assertEqual(search_home_based(self.net, "CAR-01", 3).contacted_nodes, 2)
        self.assertEqual(search_chord(self.net, "CAR-01", 3).contacted_nodes, 2)
        self.assertEqual(search_hierarchical(self.net, "CAR-01", 3).contacted_nodes, 5)
        self.assertEqual(search_hierarchical(self.net, "CAR-01", 17).contacted_nodes, 3)

    def test_cyclic_forwarding_and_missing_car(self) -> None:
        self.net.move_car("CAR-01", 9)
        self.assertEqual(search_forwarding_pointers(self.net, "CAR-01", 3).target_node, 9)
        for res in compare_all_methods(self.net, "CAR-NONE", 3):
            self.assertFalse(res.found)

    def test_chord_wraparound(self) -> None:
        self.assertEqual(self.net.chord_successor(26), 3)
        self.assertEqual(self.net.chord_successor(31), 3)
        self.assertEqual(self.net.next_ring_node(25), 3)

    def test_requirement3_report(self) -> None:
        report = run_requirement3_experiment()
        self.assertEqual(report["route"], [3, 9, 17, 25])
        self.assertEqual(len(report["results"]), 6)


def run_self_tests() -> None:
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(_BuiltInTests)
    runner = unittest.TextTestRunner(verbosity=2)
    result = runner.run(suite)
    sys.exit(0 if result.wasSuccessful() else 1)


# =============================================================================
# 8. ENTRYPOINT
# =============================================================================
def main() -> None:
    ensure_utf8_console()
    parser = argparse.ArgumentParser(
        description="Mô phỏng hệ thống định vị ô tô kết nối mạng (4 nút 3, 9, 17, 25)."
    )
    parser.add_argument(
        "--demo",
        action="store_true",
        help="Chạy ngay kịch bản thực nghiệm Yêu cầu 3 (CAR-01: 3 -> 9 -> 17 -> 25).",
    )
    parser.add_argument(
        "--web",
        action="store_true",
        help="Khởi chạy giao diện web trực quan tại http://127.0.0.1:8765.",
    )
    parser.add_argument(
        "--test",
        action="store_true",
        help="Chạy bộ kiểm thử tự động tích hợp sẵn.",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=8765,
        help="Cổng HTTP cho chế độ --web (mặc định: 8765).",
    )
    args = parser.parse_args()

    if args.test:
        run_self_tests()
    elif args.web:
        run_server(port=args.port)
    elif args.demo:
        run_demo_cli()
    else:
        run_interactive_cli()


if __name__ == "__main__":
    main()
