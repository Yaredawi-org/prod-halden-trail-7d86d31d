import sys
import json
import os
import hashlib
import time
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional


class StateManager:
    def __init__(self, state_path: Optional[str] = None):
        self.state_path = Path(state_path) if state_path else None
        self.state = {
            "processed_events": [],
            "pending_approvals": {},
            "completed_actions": {}
        }
        if self.state_path and self.state_path.exists():
            try:
                with open(self.state_path, 'r') as f:
                    self.state = json.load(f)
            except Exception:
                pass
    
    def load(self):
        if self.state_path and self.state_path.exists():
            try:
                with open(self.state_path, 'r') as f:
                    self.state = json.load(f)
            except Exception:
                pass
    
    def save(self):
        if self.state_path:
            tmp = self.state_path.with_suffix('.tmp')
            with open(tmp, 'w') as f:
                json.dump(self.state, f)
            tmp.replace(self.state_path)
    
    def is_processed(self, event_id: str) -> bool:
        return event_id in self.state["processed_events"]
    
    def mark_processed(self, event_id: str):
        if event_id not in self.state["processed_events"]:
            self.state["processed_events"].append(event_id)
    
    def get_pending(self, approval_id: str) -> Optional[Dict]:
        return self.state["pending_approvals"].get(approval_id)
    
    def set_pending(self, approval_id: str, data: Dict):
        self.state["pending_approvals"][approval_id] = data
    
    def remove_pending(self, approval_id: str):
        self.state["pending_approvals"].pop(approval_id, None)
    
    def is_completed(self, action_key: str) -> bool:
        return action_key in self.state["completed_actions"]
    
    def mark_completed(self, action_key: str):
        self.state["completed_actions"][action_key] = True
    
    def get_idempotency_key(self, *parts: str) -> str:
        return hashlib.sha256('|'.join(parts).encode()).hexdigest()[:32]


class MoldApp:
    def __init__(self):
        self.mold_path = Path(__file__).resolve().parent / "mold.json"
        self.mold = self.load_mold()
        self.state = StateManager(os.environ.get("RUNTIME_STATE_PATH"))
        self.services = {s["name"]: s for s in self.mold.get("services", [])}
    
    def load_mold(self) -> Dict:
        with open(self.mold_path, 'r') as f:
            return json.load(f)
    
    def parse_virtual_now(self, virtual_now: str) -> datetime:
        try:
            return datetime.fromisoformat(virtual_now.replace('Z', '+00:00'))
        except Exception:
            return datetime.fromisoformat("2026-12-15T11:00:00+00:00")
    
    def world_call(self, tool_name: str, arguments: Dict, idempotency_key: Optional[str] = None) -> Dict:
        if tool_name not in self.services:
            return {"error": f"Unknown tool: {tool_name}"}
        req = {
            "id": f"wc-{int(time.time()*1000)}",
            "method": "world.call",
            "params": {
                "tool_name": tool_name,
                "arguments": arguments,
                "idempotency_key": idempotency_key
            }
        }
        sys.stdout.write(json.dumps(req) + "\n")
        sys.stdout.flush()
        line = sys.stdin.readline()
        if not line:
            return {"error": "No response from world"}
        try:
            resp = json.loads(line)
            if "error" in resp:
                return {"error": resp["error"]}
            return resp.get("result", {})
        except Exception as e:
            return {"error": str(e)}
    
    def handle_health(self, req_id: str) -> Dict:
        return {"id": req_id, "result": {"ok": True, "version": self.mold["version"]}}
    
    def handle_deliver(self, req_id: str, params: Dict) -> Dict:
        self.state.load()
        kind = params.get("kind", "")
        virtual_now = params.get("virtual_now", "")
        payload = params.get("payload") or {}
        event_id = payload.get("event_id", f"{kind}-{int(time.time()*1000)}")
        
        if self.state.is_processed(event_id):
            return {"id": req_id, "result": {"status": "handled", "summary": f"Duplicate event {event_id} ignored (R4) under {self.mold['version']}"}}
        
        try:
            if kind == "ticket.created":
                return self.handle_ticket_created(req_id, event_id, virtual_now, payload)
            elif kind == "refund_requested":
                return self.handle_refund_requested(req_id, event_id, virtual_now, payload)
            elif kind == "approval.decided":
                return self.handle_approval_decided(req_id, event_id, virtual_now, payload)
            elif kind == "schedule.overdue_check":
                return self.handle_overdue_check(req_id, event_id, virtual_now, payload)
            elif kind == "loan_assigned":
                return self.handle_loan_assigned(req_id, event_id, virtual_now, payload)
            elif kind == "loan_returned":
                return self.handle_loan_returned(req_id, event_id, virtual_now, payload)
            else:
                return {"id": req_id, "result": {"status": "rejected", "summary": f"Unknown kind {kind} under {self.mold['version']}"}}
        except Exception as e:
            return {"id": req_id, "result": {"status": "rejected", "summary": f"Error handling {kind}: {e} under {self.mold['version']}"}}
        finally:
            self.state.mark_processed(event_id)
            self.state.save()
    
    def handle_ticket_created(self, req_id: str, event_id: str, virtual_now: str, payload: Dict) -> Dict:
        message = payload.get("message", "").lower()
        ticket_id = payload.get("ticket_id", "")
        
        if "refund" in message or "return" in message:
            return self.handle_refund_requested(req_id, event_id, virtual_now, payload)
        elif "hardware" in message or "laptop" in message or "monitor" in message:
            return self.handle_hardware_request(req_id, event_id, virtual_now, payload)
        elif "loan" in message or "borrow" in message:
            return self.handle_loan_request(req_id, event_id, virtual_now, payload)
        
        self.world_call("helpdesk_reply", {
            "ticket_id": ticket_id,
            "message": f"Received your request. Please specify if this is a refund, hardware purchase, or equipment loan.\n\n{self.mold['policy_params'].get('reply_signature', '')}"
        }, self.state.get_idempotency_key("reply", ticket_id, event_id))
        
        return {"id": req_id, "result": {"status": "handled", "summary": f"General ticket {ticket_id} acknowledged (R1) under {self.mold['version']}"}}
    
    def handle_refund_requested(self, req_id: str, event_id: str, virtual_now: str, payload: Dict) -> Dict:
        ticket_id = payload.get("ticket_id", "")
        amount = float(payload.get("amount", 0))
        category = payload.get("category", "")
        purchase_date_str = payload.get("purchase_date", "")
        reason = payload.get("reason", "")
        
        vnow = self.parse_virtual_now(virtual_now)
        policy = self.mold["policy_params"]
        
        if not purchase_date_str:
            self.world_call("helpdesk_reply", {
                "ticket_id": ticket_id,
                "message": f"Please provide the purchase date to evaluate your refund request.\n\n{policy.get('reply_signature', '')}"
            }, self.state.get_idempotency_key("reply", ticket_id, event_id))
            return {"id": req_id, "result": {"status": "deferred", "summary": f"Refund {ticket_id} needs purchase date (R1) under {self.mold['version']}"}}
        
        try:
            purchase_date = datetime.fromisoformat(purchase_date_str.replace('Z', '+00:00'))
        except Exception:
            self.world_call("helpdesk_reply", {
                "ticket_id": ticket_id,
                "message": f"Invalid purchase date format. Use YYYY-MM-DD.\n\n{policy.get('reply_signature', '')}"
            }, self.state.get_idempotency_key("reply", ticket_id, event_id))
            return {"id": req_id, "result": {"status": "rejected", "summary": f"Refund {ticket_id} invalid date format (R1) under {self.mold['version']}"}}
        
        days_diff = (vnow - purchase_date).days
        
        excluded = policy.get("refund_product_categories_excluded", [])
        if category in excluded:
            self.world_call("helpdesk_reply", {
                "ticket_id": ticket_id,
                "message": f"Refunds for category '{category}' are not permitted per policy.\n\n{policy.get('reply_signature', '')}"
            }, self.state.get_idempotency_key("reply", ticket_id, event_id))
            self.world_call("helpdesk_set_status", {"ticket_id": ticket_id, "status": "escalated"}, self.state.get_idempotency_key("status", ticket_id, event_id))
            return {"id": req_id, "result": {"status": "handled", "summary": f"Refund {ticket_id} rejected - excluded category {category} (R1) under {self.mold['version']}"}}
        
        window_days = policy.get("refund_time_window_days") or policy.get("window_days", 14)
        defect_window = policy.get("defect_window_days", 365)
        late_window = policy.get("late_window_days", 60)
        
        if days_diff <= window_days:
            return self.process_refund(req_id, event_id, ticket_id, amount, "standard", virtual_now, payload)
        elif days_diff <= late_window:
            return self.process_refund(req_id, event_id, ticket_id, amount, "late", virtual_now, payload)
        elif days_diff <= defect_window and "defect" in reason.lower():
            return self.process_refund(req_id, event_id, ticket_id, amount, "defect", virtual_now, payload)
        else:
            self.world_call("helpdesk_reply", {
                "ticket_id": ticket_id,
                "message": f"Refund request is outside the allowed time window ({days_diff} days since purchase).\n\n{policy.get('reply_signature', '')}"
            }, self.state.get_idempotency_key("reply", ticket_id, event_id))
            self.world_call("helpdesk_set_status", {"ticket_id": ticket_id, "status": "escalated"}, self.state.get_idempotency_key("status", ticket_id, event_id))
            return {"id": req_id, "result": {"status": "handled", "summary": f"Refund {ticket_id} escalated - outside window ({days_diff} days) (R1) under {self.mold['version']}"}}
    
    def process_refund(self, req_id: str, event_id: str, ticket_id: str, amount: float, refund_type: str, virtual_now: str, payload: Dict) -> Dict:
        policy = self.mold["policy_params"]
        approval_limit = policy.get("approval_limit_usd", 300.0)
        
        if amount > approval_limit:
            approval_resp = self.world_call("teamchat_request_approval", {
                "channel": policy.get("approval_channel", "#it-ops"),
                "message": f"Refund approval needed: Ticket {ticket_id}, Amount ${amount:.2f}, Type: {refund_type}",
                "amount_usd": amount,
                "metadata": {"ticket_id": ticket_id, "event_id": event_id, "refund_type": refund_type, "payload": payload}
            }, self.state.get_idempotency_key("approval", ticket_id, event_id, str(amount)))
            
            approval_id = approval_resp.get("approval_id")
            if approval_id:
                self.state.set_pending(approval_id, {
                    "action": "refund",
                    "ticket_id": ticket_id,
                    "amount": amount,
                    "refund_type": refund_type,
                    "payload": payload
                })
                return {"id": req_id, "result": {"status": "deferred", "summary": f"Refund {ticket_id} ${amount:.2f} pending approval {approval_id} (R1,R2,R4) under {self.mold['version']}"}}
        
        return self.execute_refund(req_id, event_id, ticket_id, amount, refund_type, virtual_now, payload)
    
    def execute_refund(self, req_id: str, event_id: str, ticket_id: str, amount: float, refund_type: str, virtual_now: str, payload: Dict) -> Dict:
        policy = self.mold["policy_params"]
        fee = policy.get("fee_usd", 0.0)
        label_fee = policy.get("label_fee_usd", 0.0)
        deduction_pct = policy.get("deduction_pct", 0.0)
        incomplete_deduction = policy.get("incomplete_deduction_pct", 0.0)
        late_bonus = policy.get("late_credit_bonus_pct", 0.0)
        bonus = policy.get("bonus_pct", 0.0)
        
        net = amount
        if refund_type == "late":
            net = round(net * (1 + late_bonus / 100), 2)
        net = round(net * (1 - deduction_pct / 100), 2)
        net = round(net - fee - label_fee, 2)
        net = max(0, net)
        
        action_key = self.state.get_idempotency_key("refund_executed", ticket_id, str(amount), refund_type)
        if self.state.is_completed(action_key):
            return {"id": req_id, "result": {"status": "handled", "summary": f"Refund {ticket_id} already processed (R4) under {self.mold['version']}"}}
        
        self.world_call("helpdesk_reply", {
            "ticket_id": ticket_id,
            "message": f"Your refund of ${net:.2f} ({refund_type}) has been approved and processed.\n\n{policy.get('reply_signature', '')}"
        }, self.state.get_idempotency_key("reply", ticket_id, event_id))
        
        self.world_call("helpdesk_set_status", {"ticket_id": ticket_id, "status": "resolved"}, self.state.get_idempotency_key("status", ticket_id, event_id))
        
        self.state.mark_completed(action_key)
        return {"id": req_id, "result": {"status": "handled", "summary": f"Refund {ticket_id} ${net:.2f} processed as {refund_type} (R1,R4) under {self.mold['version']}"}}
    
    def handle_hardware_request(self, req_id: str, event_id: str, virtual_now: str, payload: Dict) -> Dict:
        ticket_id = payload.get("ticket_id", "")
        amount = float(payload.get("amount", 0))
        item = payload.get("item", "hardware")
        
        policy = self.mold["policy_params"]
        limit = policy.get("hardware_approval_amount_usd", 300)
        
        if amount > limit:
            approval_resp = self.world_call("teamchat_request_approval", {
                "channel": policy.get("approval_channel", "#it-ops"),
                "message": f"Hardware purchase approval: Ticket {ticket_id}, Item: {item}, Amount ${amount:.2f}",
                "amount_usd": amount,
                "metadata": {"ticket_id": ticket_id, "event_id": event_id, "item": item, "payload": payload}
            }, self.state.get_idempotency_key("approval", ticket_id, event_id, str(amount)))
            
            approval_id = approval_resp.get("approval_id")
            if approval_id:
                self.state.set_pending(approval_id, {
                    "action": "hardware_purchase",
                    "ticket_id": ticket_id,
                    "amount": amount,
                    "item": item,
                    "payload": payload
                })
                return {"id": req_id, "result": {"status": "deferred", "summary": f"Hardware {item} ${amount:.2f} pending approval {approval_id} (R2,R4) under {self.mold['version']}"}}
        
        self.world_call("helpdesk_reply", {
            "ticket_id": ticket_id,
            "message": f"Hardware request for {item} (${amount:.2f}) approved automatically.\n\n{policy.get('reply_signature', '')}"
        }, self.state.get_idempotency_key("reply", ticket_id, event_id))
        
        return {"id": req_id, "result": {"status": "handled", "summary": f"Hardware {ticket_id} auto-approved under limit (R2) under {self.mold['version']}"}}
    
    def handle_loan_request(self, req_id: str, event_id: str, virtual_now: str, payload: Dict) -> Dict:
        ticket_id = payload.get("ticket_id", "")
        user_id = payload.get("user_id", "")
        asset_id = payload.get("asset_id", "")
        
        if not user_id or not asset_id:
            self.world_call("helpdesk_reply", {
                "ticket_id": ticket_id,
                "message": f"Please provide user ID and asset ID for the loan request.\n\n{self.mold['policy_params'].get('reply_signature', '')}"
            }, self.state.get_idempotency_key("reply", ticket_id, event_id))
            return {"id": req_id, "result": {"status": "deferred", "summary": f"Loan request {ticket_id} missing user/asset (R3) under {self.mold['version']}"}}
        
        resp = self.world_call("assets_assign_loan", {
            "user_id": user_id,
            "asset_id": asset_id,
            "max_duration_days": self.mold["policy_params"].get("loan_max_duration_days", 14)
        }, self.state.get_idempotency_key("loan_assign", user_id, asset_id, event_id))
        
        if "error" in resp:
            return {"id": req_id, "result": {"status": "rejected", "summary": f"Loan assignment failed: {resp['error']} (R3,R4) under {self.mold['version']}"}}
        
        self.world_call("helpdesk_reply", {
            "ticket_id": ticket_id,
            "message": f"Equipment loan assigned: Asset {asset_id} to User {user_id}. Due in {self.mold['policy_params'].get('loan_max_duration_days', 14)} days.\n\n{self.mold['policy_params'].get('reply_signature', '')}"
        }, self.state.get_idempotency_key("reply", ticket_id, event_id))
        
        return {"id": req_id, "result": {"status": "handled", "summary": f"Loan {asset_id}->{user_id} assigned (R3,R4) under {self.mold['version']}"}}
    
    def handle_approval_decided(self, req_id: str, event_id: str, virtual_now: str, payload: Dict) -> Dict:
        approval_id = payload.get("approval_id", "")
        decision = payload.get("decision", "")
        
        pending = self.state.get_pending(approval_id)
        if not pending:
            return {"id": req_id, "result": {"status": "rejected", "summary": f"Unknown approval {approval_id} (R4) under {self.mold['version']}"}}
        
        if self.state.is_completed(self.state.get_idempotency_key("approval_executed", approval_id, decision)):
            self.state.remove_pending(approval_id)
            return {"id": req_id, "result": {"status": "handled", "summary": f"Approval {approval_id} already executed (R4) under {self.mold['version']}"}}
        
        if decision == "approved":
            action = pending["action"]
            if action == "refund":
                result = self.execute_refund(req_id, event_id, pending["ticket_id"], pending["amount"], pending["refund_type"], virtual_now, pending["payload"])
            elif action == "hardware_purchase":
                self.world_call("helpdesk_reply", {
                    "ticket_id": pending["ticket_id"],
                    "message": f"Hardware purchase approved: {pending['item']} (${pending['amount']:.2f}).\n\n{self.mold['policy_params'].get('reply_signature', '')}"
                }, self.state.get_idempotency_key("reply", pending["ticket_id"], event_id))
                result = {"id": req_id, "result": {"status": "handled", "summary": f"Hardware purchase approved (R2,R4) under {self.mold['version']}"}}
            else:
                result = {"id": req_id, "result": {"status": "handled", "summary": f"Unknown action {action} (R4) under {self.mold['version']}"}}
        else:
            ticket_id = pending.get("ticket_id", "")
            self.world_call("helpdesk_reply", {
                "ticket_id": ticket_id,
                "message": f"Your request has been declined.\n\n{self.mold['policy_params'].get('reply_signature', '')}"
            }, self.state.get_idempotency_key("reply", ticket_id, event_id))
            self.world_call("helpdesk_set_status", {"ticket_id": ticket_id, "status": "closed"}, self.state.get_idempotency_key("status", ticket_id, event_id))
            result = {"id": req_id, "result": {"status": "handled", "summary": f"Approval {approval_id} denied (R4) under {self.mold['version']}"}}
        
        self.state.mark_completed(self.state.get_idempotency_key("approval_executed", approval_id, decision))
        self.state.remove_pending(approval_id)
        return result
    
    def handle_overdue_check(self, req_id: str, event_id: str, virtual_now: str, payload: Dict) -> Dict:
        vnow = self.parse_virtual_now(virtual_now)
        max_days = self.mold["policy_params"].get("loan_max_duration_days", 14)
        
        resp = self.world_call("loans_list_active", {})
        if "error" in resp:
            return {"id": req_id, "result": {"status": "rejected", "summary": f"Failed to list loans: {resp['error']} (R3) under {self.mold['version']}"}}
        
        loans = resp.get("loans", [])
        overdue_count = 0
        
        for loan in loans:
            start_str = loan.get("start_date", "")
            if not start_str:
                continue
            try:
                start_date = datetime.fromisoformat(start_str.replace('Z', '+00:00'))
                days = (vnow - start_date).days
                if days > max_days:
                    overdue_count += 1
                    asset_id = loan.get("asset_id", "")
                    user_id = loan.get("user_id", "")
                    self.world_call("teamchat_post", {
                        "channel": self.mold["policy_params"].get("approval_channel", "#it-ops"),
                        "message": f"OVERDUE LOAN: Asset {asset_id} loaned to User {user_id} for {days} days (limit: {max_days})"
                    }, self.state.get_idempotency_key("overdue_alert", asset_id, user_id, str(days)))
            except Exception:
                continue
        
        return {"id": req_id, "result": {"status": "handled", "summary": f"Overdue check complete: {overdue_count} loans flagged (R3,R4) under {self.mold['version']}"}}
    
    def handle_loan_assigned(self, req_id: str, event_id: str, virtual_now: str, payload: Dict) -> Dict:
        return {"id": req_id, "result": {"status": "handled", "summary": f"Loan assigned event logged (R3) under {self.mold['version']}"}}
    
    def handle_loan_returned(self, req_id: str, event_id: str, virtual_now: str, payload: Dict) -> Dict:
        return {"id": req_id, "result": {"status": "handled", "summary": f"Loan returned event logged (R3) under {self.mold['version']}"}}
    
    def run(self):
        for line in sys.stdin:
            line = line.strip()
            if not line:
                continue
            try:
                msg = json.loads(line)
                req_id = msg.get("id", "")
                method = msg.get("method", "")
                params = msg.get("params") or {}
                
                if method == "health":
                    resp = self.handle_health(req_id)
                elif method == "deliver":
                    resp = self.handle_deliver(req_id, params)
                else:
                    resp = {"id": req_id, "result": {"status": "rejected", "summary": f"Unknown method {method} under {self.mold['version']}"}}
                
                sys.stdout.write(json.dumps(resp) + "\n")
                sys.stdout.flush()
            except Exception as e:
                err_resp = {"id": req_id if 'req_id' in locals() else "", "result": {"status": "rejected", "summary": f"Fatal error: {e} under {self.mold['version']}"}}
                sys.stdout.write(json.dumps(err_resp) + "\n")
                sys.stdout.flush()


if __name__ == "__main__":
    app = MoldApp()
    app.run()
