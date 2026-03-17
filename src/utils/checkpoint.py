"""Checkpoint system for resumable pipeline execution."""

import json
from pathlib import Path
from datetime import datetime
from typing import Dict, Any, Optional
from loguru import logger
from src.utils.exceptions import CheckpointError


class CheckpointManager:
    """Manage pipeline checkpoints for resumable execution."""
    
    def __init__(self, checkpoint_dir: Path = Path("data/checkpoints")):
        """
        Initialize checkpoint manager.
        
        Args:
            checkpoint_dir: Directory to store checkpoint files
        """
        self.checkpoint_dir = checkpoint_dir
        self.checkpoint_dir.mkdir(parents=True, exist_ok=True)
        self.checkpoint_file = self.checkpoint_dir / "pipeline_state.json"
    
    def save_checkpoint(self, state: Dict[str, Any]):
        """
        Save pipeline state checkpoint.
        
        Args:
            state: Dictionary containing pipeline state
                Expected keys: 'completed_steps', 'current_step', 'metadata'
        """
        try:
            state['timestamp'] = datetime.now().isoformat()
            
            with open(self.checkpoint_file, 'w') as f:
                json.dump(state, f, indent=2)
            
            logger.info(f"Checkpoint saved: {state.get('current_step', 'unknown')}")
            
        except Exception as e:
            logger.error(f"Failed to save checkpoint: {e}")
            raise CheckpointError(f"Checkpoint save failed: {e}")
    
    def load_checkpoint(self) -> Optional[Dict[str, Any]]:
        """
        Load pipeline state from checkpoint.
        
        Returns:
            Pipeline state dictionary or None if no checkpoint exists
        """
        if not self.checkpoint_file.exists():
            logger.info("No checkpoint found")
            return None
        
        try:
            with open(self.checkpoint_file, 'r') as f:
                state = json.load(f)
            
            logger.info(
                f"Checkpoint loaded: {len(state.get('completed_steps', []))} steps completed"
            )
            return state
            
        except Exception as e:
            logger.error(f"Failed to load checkpoint: {e}")
            raise CheckpointError(f"Checkpoint load failed: {e}")
    
    def is_step_completed(self, step_name: str) -> bool:
        """
        Check if a step has been completed.
        
        Args:
            step_name: Name of the step to check
            
        Returns:
            True if step was completed
        """
        state = self.load_checkpoint()
        if state is None:
            return False
        
        completed = state.get('completed_steps', [])
        return step_name in completed
    
    def mark_step_completed(self, step_name: str, metadata: Optional[Dict] = None):
        """
        Mark a step as completed.
        
        Args:
            step_name: Name of the completed step
            metadata: Optional metadata about the step
        """
        state = self.load_checkpoint() or {'completed_steps': [], 'step_metadata': {}}
        
        if step_name not in state['completed_steps']:
            state['completed_steps'].append(step_name)
        
        state['current_step'] = step_name
        
        if metadata:
            state['step_metadata'][step_name] = metadata
        
        self.save_checkpoint(state)
    
    def clear_checkpoint(self):
        """Clear checkpoint file."""
        if self.checkpoint_file.exists():
            self.checkpoint_file.unlink()
            logger.info("Checkpoint cleared")
    
    def get_next_step(self, all_steps: list) -> Optional[str]:
        """
        Get the next step to execute based on checkpoint.
        
        Args:
            all_steps: List of all pipeline steps in order
            
        Returns:
            Name of next step to execute, or None if all complete
        """
        state = self.load_checkpoint()
        if state is None:
            return all_steps[0] if all_steps else None
        
        completed = state.get('completed_steps', [])
        
        for step in all_steps:
            if step not in completed:
                return step
        
        return None  # All steps completed


# Global instance
checkpoint_manager = CheckpointManager()
