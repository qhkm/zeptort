#[cfg(feature = "tui")]
pub fn run_tui(addr: &str, token: Option<String>) {
    use crossterm::{
        event::{self, Event, KeyCode},
        terminal::{self, EnterAlternateScreen, LeaveAlternateScreen},
        ExecutableCommand,
    };
    use ratatui::{prelude::*, widgets::*};
    use std::io;

    use crate::cli::client::DaemonClient;
    use crate::cli::top::format_dashboard;

    let client = DaemonClient::new(addr, token);

    terminal::enable_raw_mode().expect("failed to enable raw mode");
    let mut stdout = io::stdout();
    stdout
        .execute(EnterAlternateScreen)
        .expect("enter alt screen");
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend).expect("create terminal");

    loop {
        // Fetch data (errors become defaults)
        let processes = client.processes().unwrap_or_default();
        let metrics = client.metrics().unwrap_or_default();
        let verify = client.journal_verify();
        let approvals = client.approvals().unwrap_or_default();

        let text = format_dashboard(&processes, &metrics, &verify, &approvals);

        terminal
            .draw(|frame| {
                let area = frame.area();
                let block = Block::default()
                    .borders(Borders::ALL)
                    .title(" ZeptoRT ")
                    .title_alignment(Alignment::Center);
                let paragraph = Paragraph::new(text.clone())
                    .block(block)
                    .wrap(Wrap { trim: false });
                frame.render_widget(paragraph, area);

                // Bottom help bar
                let help = Paragraph::new(" q: quit  r: refresh ")
                    .style(Style::default().fg(Color::DarkGray));
                let help_area = Rect::new(
                    area.x + 1,
                    area.y + area.height.saturating_sub(1),
                    area.width.saturating_sub(2),
                    1,
                );
                frame.render_widget(help, help_area);
            })
            .expect("draw");

        // Poll for input (1 second timeout = refresh rate)
        if event::poll(std::time::Duration::from_secs(1)).unwrap_or(false) {
            if let Ok(Event::Key(key)) = event::read() {
                match key.code {
                    KeyCode::Char('q') | KeyCode::Char('Q') | KeyCode::Esc => break,
                    KeyCode::Char('r') | KeyCode::Char('R') => continue, // immediate refresh
                    _ => {}
                }
            }
        }
    }

    // Cleanup
    terminal::disable_raw_mode().ok();
    io::stdout().execute(LeaveAlternateScreen).ok();
}
