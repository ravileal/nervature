import { StrictMode } from 'react';
import { createRoot } from 'react-dom/client';

// Kit CSS first (tokens, then one entry per component in use), page layout last
// so the layout rules win over the component defaults they intentionally touch.
import '@ravileal/ui/css/tokens.css';
import '@ravileal/ui/css/components/Alert.css';
import '@ravileal/ui/css/components/AppHeader.css';
import '@ravileal/ui/css/components/Badge.css';
import '@ravileal/ui/css/components/Button.css';
import '@ravileal/ui/css/components/Card.css';
import '@ravileal/ui/css/components/Chip.css';
import '@ravileal/ui/css/components/Drawer.css';
import '@ravileal/ui/css/components/Dropdown.css';
import '@ravileal/ui/css/components/DropdownMenu.css';
import '@ravileal/ui/css/components/EmptyState.css';
import '@ravileal/ui/css/components/FooterNote.css';
import '@ravileal/ui/css/components/FreshnessStamp.css';
import '@ravileal/ui/css/components/KVGrid.css';
import '@ravileal/ui/css/components/Legend.css';
import '@ravileal/ui/css/components/ListScreen.css';
import '@ravileal/ui/css/components/MetaList.css';
import '@ravileal/ui/css/components/NoteBlock.css';
import '@ravileal/ui/css/components/Segmented.css';
import '@ravileal/ui/css/components/Select.css';
import '@ravileal/ui/css/components/StatCard.css';
import '@ravileal/ui/css/components/StatusDot.css';
import '@ravileal/ui/css/components/Timeline.css';
import '@ravileal/ui/css/components/ToneText.css';
import './app.css';

import App from './App';

const container = document.getElementById('root');
if (!container) throw new Error('missing #root');

createRoot(container).render(
  <StrictMode>
    <App />
  </StrictMode>,
);
